import type { BlockInfo } from "./block_info.ts";
import {
  createType,
  type SchemaLike,
  type ValueOptions,
} from "../type/create_type.ts";
import type { Type } from "../schemas/type.ts";
import type { IWritableBuffer } from "./buffers/buffer.ts";
import { WritableTap } from "./tap.ts";
import { BLOCK_TYPE, HEADER_TYPE, MAGIC_BYTES } from "./avro_constants.ts";
import type { Encoder, EncoderRegistry } from "./encoders/encoder.ts";
import { DeflateEncoder } from "./encoders/deflate_encoder.ts";
import { NullEncoder } from "./encoders/null_encoder.ts";
import { encode as encodeString } from "./text_encoding.ts";
import { DirectSyncWritableTap } from "./direct_writable_tap_sync.ts";
import { ValidationError } from "../schemas/error.ts";
import { schemaText } from "../schemas/schema_text.ts";

/**
 * Default block size in bytes for Avro data blocks.
 * Set to 64000 to match the default used by the Java Avro libraries.
 */
const DEFAULT_BLOCK_SIZE_BYTES = 64000;
const SYNC_MARKER_SIZE = 16;

/**
 * Type for initializing metadata in an Avro file header.
 * Can be a Map of string keys to Uint8Array values, or a plain object with string or Uint8Array values.
 */
export type MetadataInit =
  | Map<string, Uint8Array>
  | Record<string, string | Uint8Array>;

/**
 * Options for configuring an AvroFileWriter.
 */
export interface AvroWriterOptions extends ValueOptions {
  /**
   * The Avro schema defining the structure of records to be written.
   */
  schema: SchemaLike;
  /**
   * The compression codec to use for data blocks. Defaults to "null" (no compression).
   */
  codec?: string;
  /**
   * The maximum size in bytes for data blocks. Defaults to 64000 bytes.
   */
  blockSize?: number;
  /**
   * A 16-byte sync marker used to delineate blocks. If not provided, a random one is generated.
   */
  syncMarker?: Uint8Array;
  /**
   * Additional metadata to include in the Avro file header.
   * Keys that start with "avro." are reserved and are refused.
   */
  metadata?: MetadataInit;
  /**
   * Custom encoders for compression codecs not built into the library.
   */
  encoders?: EncoderRegistry;
  /**
   * Called after each block is written, in the order of the file, also for the
   * blocks that `append()` and `close()` write. If it throws, the writer treats
   * that as a failed write. It must not be async: the writer does not wait for a
   * promise that it returns, and does not see its errors.
   */
  onBlock?: (block: BlockInfo) => void;
}

/**
 * Low-level writer for Avro object container files that manages schema
 * serialization, block encoding, metadata, and sync markers.
 */
export class AvroFileWriter {
  #tap: WritableTap;
  #schemaType: Type;
  #codec: string;
  #encoder: Encoder;
  #blockSize: number;
  #syncMarker: Uint8Array;
  #metadata: Map<string, Uint8Array>;
  #onBlock?: (block: BlockInfo) => void;

  /** The encoded records of the block being filled. */
  #block = new DirectSyncWritableTap();
  #blockCount = 0;
  #isWritingRecord = false;

  /**
   * Settles when everything handed over so far, the header first, is written.
   * Each block waits for it, so that blocks cannot mix when calls overlap. If a
   * write fails, all later ones fail with the same error: the file is broken at
   * that point, so nothing should follow.
   */
  #output?: Promise<void>;
  /**
   * How many parts of the file still have to be written: the header, and the
   * blocks handed over so far. It starts at 1 for the header, which every file
   * has and nothing has written yet. At 0, `append()` has nothing to wait for,
   * which saves time.
   */
  #unwritten = 1;
  /** Set when a write fails, for calls made after that. */
  #failure?: { error: unknown };
  #closing?: Promise<void>;

  #builtInEncoders: EncoderRegistry;
  #customEncoders: EncoderRegistry;

  /**
   * Creates a new AvroFileWriter.
   * @param buffer The writable buffer to write to.
   * @param options Configuration options including schema and codec.
   */
  constructor(buffer: IWritableBuffer, options: AvroWriterOptions) {
    if (!options || !options.schema) {
      throw new Error("Avro writer requires a schema.");
    }

    this.#tap = new WritableTap(buffer);
    this.#schemaType = createType(options.schema, {
      wrapUnions: options.wrapUnions,
      longEncoding: options.longEncoding,
    });
    this.#codec = options.codec ?? "null";
    this.#blockSize = this.#validateBlockSize(options.blockSize);
    this.#syncMarker = this.#initializeSyncMarker(options.syncMarker);
    this.#onBlock = options.onBlock;

    this.#builtInEncoders = {
      "null": new NullEncoder(),
      "deflate": new DeflateEncoder(),
    };
    this.#customEncoders = this.#validateCustomEncoders(options.encoders);
    this.#encoder = this.#resolveEncoder(this.#codec);

    this.#metadata = this.#buildMetadata(options.metadata);
    this.#metadata.set(
      "avro.schema",
      encodeString(schemaText(this.#schemaType.toJSON())),
    );
    if (this.#codec !== "null") {
      this.#metadata.set("avro.codec", encodeString(this.#codec));
    }
  }

  /**
   * Append a single record to the file.
   *
   * Calls may overlap: records are written in the order of the calls. Awaiting
   * each call keeps blocks from piling up in memory when the output is slow.
   */
  public async append(record: unknown): Promise<void> {
    this.#ensureOpen();

    // Encoded before anything is awaited. Otherwise a call made in the meantime
    // could overtake this one, or the caller could change the record.
    this.#writeToBlock(record);

    if (this.#block.length >= this.#blockSize) {
      await this.#writePending();
    } else if (this.#unwritten > 0) {
      await this.#startOutput();
    }
  }

  /**
   * Flush pending data and prevent further writes.
   */
  public async close(): Promise<void> {
    if (!this.#closing) {
      this.#ensureOpen();
      this.#closing = this.#writePending();
    }
    await this.#closing;
  }

  /**
   * Ensures the writer can still be used.
   * @throws The error of an earlier write if that failed, or an Error if the
   * writer is already closed.
   */
  #ensureOpen(): void {
    if (this.#failure) {
      throw this.#failure.error;
    }
    if (this.#closing) {
      throw new Error("Avro writer is already closed.");
    }
    // A getter on the record could get here. Its record is only half written, so
    // the block must not be added to or flushed.
    if (this.#isWritingRecord) {
      throw new Error("Avro writer is in the middle of writing a record.");
    }
  }

  /**
   * Validates and normalizes the block size.
   * @param blockSize The block size to validate, or undefined for default.
   * @returns The validated block size.
   * @throws RangeError if blockSize is not a positive integer.
   */
  #validateBlockSize(blockSize?: number): number {
    const size = blockSize ?? DEFAULT_BLOCK_SIZE_BYTES;
    if (!Number.isFinite(size) || !Number.isInteger(size) || size <= 0) {
      throw new RangeError("blockSize must be a positive integer byte count.");
    }
    return size;
  }

  /**
   * Initializes the sync marker, generating a random one if not provided.
   * @param marker Optional sync marker to use.
   * @returns The sync marker to use.
   * @throws Error if the provided marker is not the correct length.
   */
  #initializeSyncMarker(marker?: Uint8Array): Uint8Array {
    if (!marker) {
      const generated = new Uint8Array(SYNC_MARKER_SIZE);
      crypto.getRandomValues(generated);
      return generated;
    }

    if (marker.length !== SYNC_MARKER_SIZE) {
      throw new Error(`Sync marker must be ${SYNC_MARKER_SIZE} bytes long.`);
    }

    return marker.slice();
  }

  /**
   * Validates custom encoders, ensuring they don't override built-ins.
   * @param encoders Optional custom encoders to validate.
   * @returns The validated custom encoders.
   * @throws Error if attempting to override a built-in encoder.
   */
  #validateCustomEncoders(encoders?: EncoderRegistry): EncoderRegistry {
    if (!encoders) {
      return {};
    }

    for (const codec of Object.keys(encoders)) {
      if (codec in this.#builtInEncoders) {
        throw new Error(
          `Cannot override built-in encoder for codec: ${codec}`,
        );
      }
    }

    return { ...encoders };
  }

  /**
   * Resolves the encoder for the given codec.
   * @param codec The codec name.
   * @returns The encoder instance.
   * @throws Error if the codec is unsupported.
   */
  #resolveEncoder(codec: string): Encoder {
    if (codec in this.#builtInEncoders) {
      return this.#builtInEncoders[codec]!;
    }

    if (codec in this.#customEncoders) {
      return this.#customEncoders[codec]!;
    }

    throw new Error(`Unsupported codec: ${codec}. Provide a custom encoder.`);
  }

  /**
   * Builds the metadata map from the input.
   * @param input The metadata input to process.
   * @returns The processed metadata map.
   */
  #buildMetadata(input?: MetadataInit): Map<string, Uint8Array> {
    const metadata = new Map<string, Uint8Array>();
    if (!input) {
      return metadata;
    }

    const setEntry = (key: string, value: Uint8Array | string): void => {
      this.#assertMetadataKey(key);
      if (value instanceof Uint8Array) {
        metadata.set(key, value.slice());
      } else {
        metadata.set(key, encodeString(value));
      }
    };

    if (input instanceof Map) {
      for (const [key, value] of input.entries()) {
        setEntry(key, value);
      }
    } else {
      for (const [key, value] of Object.entries(input)) {
        setEntry(key, value);
      }
    }

    return metadata;
  }

  /**
   * Asserts that a metadata key is valid.
   * @param key The key to validate.
   * @throws Error if the key is invalid or reserved.
   */
  #assertMetadataKey(key: string): void {
    // The metadata is an Avro map, and "" is a valid map key.
    if (typeof key !== "string") {
      throw new Error("Metadata keys must be strings.");
    }
    // The specification: 'All metadata properties that start with "avro." are
    // reserved.'
    if (key.startsWith("avro.")) {
      throw new Error(
        `Metadata key "${key}" is reserved: keys that start with "avro." cannot be set.`,
      );
    }
  }

  /**
   * Writes the header if that has not been done yet.
   * @returns A promise for everything handed over so far.
   */
  #startOutput(): Promise<void> {
    return this.#output ??= this.#write(() => this.#writeHeader());
  }

  /** Runs a write to the output, remembering its error if it fails. */
  async #write(write: () => Promise<void>): Promise<void> {
    try {
      await write();
      this.#unwritten--;
    } catch (error) {
      this.#failure = { error };
      throw error;
    }
  }

  /**
   * Writes the Avro file header to the output.
   */
  async #writeHeader(): Promise<void> {
    const header = {
      magic: MAGIC_BYTES,
      meta: this.#metadata,
      sync: this.#syncMarker,
    };
    await HEADER_TYPE.write(this.#tap, header);
  }

  /**
   * Checks a record and encodes it onto the end of the block, or leaves the
   * block as it was if that fails.
   */
  #writeToBlock(record: unknown): void {
    this.#isWritingRecord = true;
    try {
      this.#schemaType.appendTo(this.#block, record);
    } catch (error) {
      if (error instanceof ValidationError) {
        throw new Error("Record does not conform to the schema.", {
          cause: error,
        });
      }
      throw error;
    } finally {
      this.#isWritingRecord = false;
    }
    this.#blockCount += 1;
  }

  /**
   * Manually flush pending records to a block.
   * This can be called to force writing of accumulated records before the block size threshold is reached.
   */
  public async flushBlock(): Promise<void> {
    this.#ensureOpen();
    await this.#writePending();
  }

  /**
   * Writes the pending records as a block, once earlier writes are done.
   * @returns A promise for everything handed over so far.
   */
  #writePending(): Promise<void> {
    const earlier = this.#startOutput();
    if (this.#blockCount === 0) {
      return earlier;
    }

    // Taken now, so that records appended while this block waits or is being
    // written go into the next one.
    const records = this.#block.toUint8Array();
    const count = this.#blockCount;
    // Room for a normal block, which may double in size as it fills up.
    this.#block.clear(4 * this.#blockSize);
    this.#blockCount = 0;
    this.#unwritten++;

    return this.#output = earlier.then(() =>
      this.#write(() => this.#writeBlock(records, count))
    );
  }

  async #writeBlock(records: Uint8Array, count: number): Promise<void> {
    const block = {
      count: BigInt(count),
      data: await this.#encoder.encode(records),
      sync: this.#syncMarker,
    };
    const offset = this.#tap.getPos();
    await BLOCK_TYPE.write(this.#tap, block);
    // Without the writer as its `this`.
    const onBlock = this.#onBlock;
    onBlock?.({ offset, end: this.#tap.getPos(), count });
  }
}
