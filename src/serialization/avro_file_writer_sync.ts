import {
  createType,
  type SchemaLike,
  type ValueOptions,
} from "../type/create_type.ts";
import type { Type } from "../schemas/type.ts";
import type { MetadataInit } from "./avro_file_writer.ts";
import { BLOCK_TYPE, HEADER_TYPE, MAGIC_BYTES } from "./avro_constants.ts";
import type { BlockInfo } from "./block_info.ts";
import type { ISyncWritable } from "./buffers/buffer_sync.ts";
import type {
  SyncEncoder,
  SyncEncoderRegistry,
} from "./encoders/encoder_sync.ts";
import { DeflateEncoderSync } from "./encoders/encoder_deflate_sync.ts";
import { NullEncoderSync } from "./encoders/encoder_null_sync.ts";
import { encode as encodeString } from "./text_encoding.ts";
import { DirectSyncWritableTap } from "./direct_writable_tap_sync.ts";
import { ValidationError } from "../schemas/error.ts";
import { SyncWritableTap } from "./tap_sync.ts";
import { schemaText } from "../schemas/schema_text.ts";
const DEFAULT_BLOCK_SIZE_BYTES = 64000;
const SYNC_MARKER_SIZE = 16;

/**
 * Options accepted by {@link SyncAvroFileWriter}.
 */
export interface SyncAvroWriterOptions extends ValueOptions {
  /** The Avro schema for records to be written. */
  schema: SchemaLike;
  /** The compression codec to use: "null" (default), "deflate" or a custom one. */
  codec?: string;
  /** Target block size in bytes before flushing (default: 64000). */
  blockSize?: number;
  /** Custom 16-byte sync marker (defaults to random). */
  syncMarker?: Uint8Array;
  /**
   * Additional user metadata to include in the header.
   * Keys that start with "avro." are reserved and are refused.
   */
  metadata?: MetadataInit;
  /**
   * Custom codec encoders. Cannot include "null" as it is built-in. One for
   * "deflate" is used instead of the built-in one.
   */
  encoders?: SyncEncoderRegistry;
  /**
   * Called after each block is written, in the order of the file, also for the
   * blocks that `append()` and `close()` write. If it throws, the writer treats
   * that as a failed write.
   */
  onBlock?: (block: BlockInfo) => void;
}

/**
 * Fully synchronous Avro container file writer.
 * Mirrors {@link AvroFileWriter} but relies on {@link SyncWritableTap} so it
 * can run where async primitives are unavailable.
 */
export class SyncAvroFileWriter {
  #tap: SyncWritableTap;
  #schemaType: Type;
  #codec: string;
  #encoder: SyncEncoder;
  #blockSize: number;
  #syncMarker: Uint8Array;
  #metadata: Map<string, Uint8Array>;
  #onBlock?: (block: BlockInfo) => void;
  /** The encoded records of the block being filled. */
  #block = new DirectSyncWritableTap();
  #blockCount = 0;
  #isWritingRecord = false;
  #headerWritten = false;
  #closed = false;
  /**
   * Set when a write fails. All later ones then fail with the same error: the
   * file is broken at that point, so nothing should follow.
   */
  #failure?: { error: unknown };
  #builtInEncoders: SyncEncoderRegistry;
  #customEncoders: SyncEncoderRegistry;

  /**
   * Creates a new synchronous Avro file writer.
   * @param buffer The writable buffer to write the Avro container to.
   * @param options Configuration options including schema and codec.
   */
  constructor(buffer: ISyncWritable, options: SyncAvroWriterOptions) {
    if (!options || !options.schema) {
      throw new Error("Avro writer requires a schema.");
    }

    this.#tap = new SyncWritableTap(buffer);
    this.#schemaType = createType(options.schema, {
      wrapUnions: options.wrapUnions,
      longEncoding: options.longEncoding,
    });
    this.#codec = options.codec ?? "null";
    this.#blockSize = this.#validateBlockSize(options.blockSize);
    this.#syncMarker = this.#initializeSyncMarker(options.syncMarker);
    this.#onBlock = options.onBlock;

    this.#builtInEncoders = {
      "null": new NullEncoderSync(),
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
   * Appends a record to the pending block, flushing when the block size is met.
   */
  public append(record: unknown): void {
    this.#ensureOpen();

    this.#writeToBlock(record);
    this.#ensureHeaderWritten();

    if (this.#block.length >= this.#blockSize) {
      this.flushBlock();
    }
  }

  /**
   * Flushes any pending data and prevents further writes.
   */
  public close(): void {
    if (this.#closed && !this.#failure) {
      return;
    }

    this.#ensureOpen();
    // Before the last block is written: a record that `onBlock` appends then
    // would not be written any more, so it must be refused.
    this.#closed = true;
    this.#writePending();
  }

  /**
   * Forces pending data into a block immediately.
   */
  public flushBlock(): void {
    this.#ensureOpen();
    this.#writePending();
  }

  #writePending(): void {
    this.#ensureHeaderWritten();

    if (this.#blockCount === 0) {
      return;
    }

    const records = this.#block.toUint8Array();
    const count = this.#blockCount;
    // Room for a normal block, which may double in size as it fills up.
    this.#block.clear(4 * this.#blockSize);
    this.#blockCount = 0;

    this.#output(() => this.#writeBlock(records, count));
  }

  #writeBlock(records: Uint8Array, count: number): void {
    const block = {
      count: BigInt(count),
      data: this.#encoder.encode(records),
      sync: this.#syncMarker,
    };
    const offset = this.#tap.getPos();
    BLOCK_TYPE.writeSync(this.#tap, block);
    // Without the writer as its `this`.
    const onBlock = this.#onBlock;
    onBlock?.({ offset, end: this.#tap.getPos(), count });
  }

  /** Runs a write to the output, remembering its error if it fails. */
  #output(write: () => void): void {
    try {
      write();
    } catch (error) {
      this.#failure = { error };
      throw error;
    }
  }

  #ensureOpen(): void {
    if (this.#failure) {
      throw this.#failure.error;
    }
    if (this.#closed) {
      throw new Error("Avro writer is already closed.");
    }
    // A getter on the record could get here. Its record is only half written, so
    // the block must not be added to or flushed.
    if (this.#isWritingRecord) {
      throw new Error("Avro writer is in the middle of writing a record.");
    }
  }

  #ensureHeaderWritten(): void {
    if (this.#headerWritten) {
      return;
    }
    this.#output(() => this.#writeHeader());
  }

  #writeHeader(): void {
    const header = {
      magic: MAGIC_BYTES,
      meta: this.#metadata,
      sync: this.#syncMarker,
    };
    HEADER_TYPE.writeSync(this.#tap, header);
    this.#headerWritten = true;
  }

  #validateBlockSize(blockSize?: number): number {
    const size = blockSize ?? DEFAULT_BLOCK_SIZE_BYTES;
    if (!Number.isFinite(size) || !Number.isInteger(size) || size <= 0) {
      throw new RangeError("blockSize must be a positive integer byte count.");
    }
    return size;
  }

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

  #validateCustomEncoders(encoders?: SyncEncoderRegistry): SyncEncoderRegistry {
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

  #resolveEncoder(codec: string): SyncEncoder {
    if (codec in this.#builtInEncoders) {
      return this.#builtInEncoders[codec]!;
    }
    if (codec in this.#customEncoders) {
      return this.#customEncoders[codec]!;
    }
    if (codec === "deflate") {
      // Only if the caller did not pass one: unlike "null", this encoder can be
      // replaced, as callers had to pass their own before there was this one.
      return new DeflateEncoderSync();
    }
    throw new Error(`Unsupported codec: ${codec}. Provide a custom encoder.`);
  }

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
}
