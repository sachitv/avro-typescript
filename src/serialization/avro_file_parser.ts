import type { Resolver } from "../schemas/resolver.ts";
import type { Type } from "../schemas/type.ts";
import { DirectSyncReadableTap } from "./direct_tap_sync.ts";
import type { Decoder, DecoderRegistry } from "./decoders/decoder.ts";
import { DeflateDecoder } from "./decoders/deflate_decoder.ts";
import { NullDecoder } from "./decoders/null_decoder.ts";
import { BLOCK_TYPE, HEADER_TYPE, MAGIC_BYTES } from "./avro_constants.ts";
import { assertNoBuiltInOverride, selectDecoder } from "./container/codec.ts";
import {
  InvalidBlockError,
  SyncMismatchError,
  TruncatedFileError,
} from "./container/errors.ts";
import { matchesSync, SYNC_SIZE } from "./container/internal/sync_marker.ts";
import {
  assertBlockWithinLimit,
  checkLimit,
  type ContainerLimits,
  DEFAULT_MAX_BLOCK_BYTES,
} from "./container/limits.ts";
import { isNeedMore } from "./container/need_more.ts";
import {
  type BlockHead,
  MAX_BLOCK_HEAD_BYTES,
  parseBlockHead,
} from "./container/parse_block_head.ts";
import { HeaderParser } from "./container/parse_header.ts";
import { chunksFromBytes, viewBytes } from "./internal/chunk_sources.ts";
import { ForwardReader } from "./internal/forward_reader.ts";
import { isUint8Array } from "./internal/is_uint8_array.ts";
import { createReaderType, createWriterType } from "./internal/schema_types.ts";
import type { ILockableStreamReadableBuffer } from "./streams/streams.ts";

// Re-export types for backward compatibility
export type { Decoder, DecoderRegistry };

// Re-export constants for backward compatibility
export { BLOCK_TYPE, HEADER_TYPE, MAGIC_BYTES };

/**
 * Internal interface for Avro file header information.
 */
export interface AvroHeader {
  /** The magic bytes that identify the file as an Avro object container file, typically "Obj\x01". */
  magic: Uint8Array;
  /** A map of metadata key-value pairs containing schema, codec, and other file information. */
  meta: Map<string, Uint8Array>;
  /** A 16-byte synchronization marker used to separate data blocks in the file. */
  sync: Uint8Array;
  /** The parsed Avro schema type derived from the schema in the metadata. */
  schemaType: Type;
}

/** The cached header, with the decoder its codec selects. */
type AvroHeaderWithDecoder = AvroHeader & { decoder: Decoder };

/**
 * Public interface for parsed Avro file header with proper typing.
 */
export interface ParsedAvroHeader {
  /** The magic bytes that identify the file as an Avro object container file, typically "Obj\x01". */
  magic: Uint8Array;
  /** A map of metadata key-value pairs containing schema, codec, and other file information. */
  meta: Map<string, Uint8Array>;
  /** A 16-byte synchronization marker used to separate data blocks in the file. */
  sync: Uint8Array;
}

/**
 * Options for parsing Avro object container files.
 */
export interface AvroFileParserOptions extends ContainerLimits {
  /** Optional reader schema used to resolve records written with a different schema. */
  readerSchema?: unknown;
  /** Custom codec decoders. Cannot include "null" or "deflate" as they are built-in. */
  decoders?: DecoderRegistry;
}

/**
 * Parser for Avro object container files that reads headers, resolves schemas,
 * and streams decoded records. It reads its source forward and holds one block
 * at a time.
 */
export class AvroFileParser {
  #reader: ForwardReader;
  #header: Promise<AvroHeaderWithDecoder> | undefined;
  #headerParser: HeaderParser;
  #maxBlockBytes: number;
  #maxItemsPerRecord: number | undefined;
  #readerSchema: unknown;
  #resolver: Resolver | undefined;
  #decoders: DecoderRegistry;
  #builtInDecoders: DecoderRegistry;

  /**
   * Creates a parser that reads `source` forward, once.
   *
   * @param source The file's bytes, which must not change while they are read,
   * or its chunks in order. The caller closes a chunk source.
   * @param options Configuration options for parsing.
   * @throws RangeError when a limit is not a positive safe integer.
   * @throws Error when the chunk source is locked by another parser; see
   * {@link AvroFileParser.releaseLock}.
   */
  public constructor(
    source: ArrayBuffer | Uint8Array | ILockableStreamReadableBuffer,
    options?: AvroFileParserOptions,
  ) {
    this.#headerParser = new HeaderParser(options);
    this.#maxBlockBytes = checkLimit(
      "maxBlockBytes",
      options?.maxBlockBytes ?? DEFAULT_MAX_BLOCK_BYTES,
    );
    this.#maxItemsPerRecord = options?.maxItemsPerRecord === undefined
      ? undefined
      : checkLimit("maxItemsPerRecord", options.maxItemsPerRecord);
    this.#readerSchema = options?.readerSchema;

    this.#builtInDecoders = {
      "null": new NullDecoder(),
      "deflate": new DeflateDecoder(),
    };
    const customDecoders = options?.decoders ?? {};
    assertNoBuiltInOverride(this.#builtInDecoders, customDecoders);
    this.#decoders = { ...customDecoders };

    // Last, so that options refused above leave the source free to use again.
    this.#reader = new ForwardReader(toChunks(source));
  }

  /**
   * Gets the parsed Avro file header with proper typing.
   *
   * @returns Promise that resolves to the parsed header information.
   * @throws AvroContainerError if the file is not a valid Avro file.
   */
  public async getHeader(): Promise<ParsedAvroHeader> {
    const header = await this.#readHeader();
    return {
      magic: header.magic,
      meta: header.meta,
      sync: header.sync,
    };
  }

  /**
   * Asynchronously iterates over all records in the Avro file.
   *
   * Blocks are read and decompressed asynchronously; records within a block
   * are decoded synchronously. As with the synchronous reader, decoding
   * recurses once per level of nesting, so values nested thousands of levels
   * deep (e.g. very long recursive linked lists) can exceed the JavaScript
   * call stack and throw a `RangeError`.
   *
   * Every iterator continues from the parser's one position in the file, so
   * use one at a time; overlapping iterators are not supported. A new iterator
   * starts at the next unread block, so stopping partway through a block skips
   * that block's remaining records.
   *
   * @returns AsyncIterableIterator that yields each record.
   * @throws AvroContainerError if the file is corrupted or ends early.
   */
  public async *iterRecords(): AsyncIterableIterator<unknown> {
    const { schemaType, sync, decoder } = await this.#readHeader();
    const reader = this.#reader;
    // First, so that a closed parser does not report a reader schema problem.
    reader.assertNotReleased();
    const resolver = this.#getResolver(schemaType);

    while (await reader.ensure(1)) {
      const { offset, count, data } = await this.#readBlock(sync, decoder);
      // The whole block is in memory, so decode it synchronously; awaiting
      // per byte here would only add microtask overhead.
      const recordTap = new DirectSyncReadableTap(data);

      for (let i = 0; i < count; i++) {
        reader.assertNotReleased();
        if (this.#maxItemsPerRecord !== undefined) {
          recordTap.limitItems(this.#maxItemsPerRecord);
        }
        yield resolver
          ? resolver.readSync(recordTap)
          : schemaType.readSync(recordTap);
      }
      reader.assertNotReleased();
      if (recordTap.canReadMore()) {
        throw new InvalidBlockError(
          offset,
          `data left over after its ${count} records`,
        );
      }
    }
  }

  /**
   * Gives up the source, so that another parser can read it. This parser cannot
   * read any more of the file. It has usually read past the last record it
   * returned, so a chunk source must be back at its start before it is used
   * again. Does not close the source.
   *
   * Later calls for records throw, even partway through a decoded block, but an
   * iterator that had already finished stays finished. A read or decode in
   * progress fails. The source is unlocked at once, or once a read in progress
   * has finished.
   */
  public releaseLock(): void {
    this.#reader.releaseLock();
  }

  /**
   * Reads, validates, and decodes the block at the reader's current offset.
   */
  async #readBlock(
    sync: Uint8Array,
    decoder: Decoder,
  ): Promise<{ offset: number; count: number; data: Uint8Array }> {
    const reader = this.#reader;
    const blockOffset = reader.offset;
    const head = await this.#readBlockHead(blockOffset);
    assertBlockWithinLimit(blockOffset, head.byteLength, this.#maxBlockBytes);

    const dataEnd = head.headLength + head.byteLength;
    const blockLength = dataEnd + SYNC_SIZE;
    if (!(await reader.ensure(blockLength))) {
      throw this.#truncated(`the block at offset ${blockOffset}`);
    }
    const block = reader.peek(blockLength);
    // Consumed first, so iterating the parser again after a mismatch
    // skips the block.
    reader.consume(blockLength);
    if (!matchesSync(block, dataEnd, sync)) {
      throw new SyncMismatchError(blockOffset);
    }

    const data = await this.#decode(
      decoder,
      block.subarray(head.headLength, dataEnd),
    );
    return { offset: blockOffset, count: head.count, data };
  }

  /**
   * Decompresses a block. The result is a copy that nothing else can change:
   * records are read from it later, and bytes values are views of it.
   */
  async #decode(decoder: Decoder, block: Uint8Array): Promise<Uint8Array> {
    // `block` is a view of the source's buffer. Closing the reader lets others
    // overwrite that buffer, even while a decoder is running. A custom decoder
    // may cache what it makes of its input, so it gets its own copy. A built-in
    // one keeps nothing, and its result is dropped below if that happened.
    const isBuiltIn = Object.values(this.#builtInDecoders).includes(decoder);
    const input = isBuiltIn ? block : new Uint8Array(block);
    let decoded: Uint8Array;
    try {
      decoded = await decoder.decode(input);
    } finally {
      this.#reader.assertNotReleased();
    }
    // Copying anything else could make zeros, which would read as records.
    if (!isUint8Array(decoded)) {
      throw new TypeError("The decoder must return a Uint8Array");
    }
    // Copied at once, as the decoder may reuse this array for another reader.
    return new Uint8Array(decoded);
  }

  /**
   * Reads the header once and caches it. Calls made while it is being read
   * share that read. A failed read is not cached: a later call tries again,
   * starting from the bytes that did arrive.
   */
  #readHeader(): Promise<AvroHeaderWithDecoder> {
    return this.#header ??= this.#parseHeader().catch((error) => {
      this.#header = undefined;
      throw error;
    });
  }

  /**
   * Reads chunks until the header is complete, then parses it. Bytes that
   * arrived past its end stay in the reader for the first block.
   */
  async #parseHeader(): Promise<AvroHeaderWithDecoder> {
    const reader = this.#reader;
    const headerParser = this.#headerParser;
    let parsed = headerParser.parse(reader.peek(reader.length));
    while (isNeedMore(parsed)) {
      if (!(await reader.ensure(parsed.minBytes ?? reader.length + 1))) {
        throw this.#truncated("the header");
      }
      parsed = headerParser.parse(reader.peek(reader.length));
    }

    const schemaType = createWriterType(parsed.schema);
    // Throws for a codec without a decoder, before any block is read.
    const decoder = selectDecoder(
      parsed.codec,
      this.#builtInDecoders,
      this.#decoders,
    );
    reader.consume(parsed.length);

    return {
      magic: MAGIC_BYTES.slice(),
      meta: parsed.meta,
      sync: parsed.sync,
      schemaType,
      decoder,
    };
  }

  /**
   * Reads the head of the block the reader is at, without consuming it. Only
   * asks for bytes the head is known to need, so a stream that pauses after a
   * short block does not hold that block back.
   */
  async #readBlockHead(blockOffset: number): Promise<BlockHead> {
    const reader = this.#reader;
    while (true) {
      const available = Math.min(reader.length, MAX_BLOCK_HEAD_BYTES);
      const head = parseBlockHead(reader.peek(available), blockOffset);
      if (!isNeedMore(head)) {
        return head;
      }
      if (!(await reader.ensure(available + 1))) {
        throw this.#truncated(`the block at offset ${blockOffset}`);
      }
    }
  }

  /** The error for a source that ended inside `section`. */
  #truncated(section: string): TruncatedFileError {
    // A release drops the bytes that say where the source ended.
    this.#reader.assertNotReleased();
    const end = this.#reader.offset + this.#reader.length;
    return new TruncatedFileError(end, section);
  }

  #getResolver(writerType: Type): Resolver | undefined {
    if (this.#readerSchema === undefined || this.#readerSchema === null) {
      return undefined;
    }

    if (this.#resolver) {
      return this.#resolver;
    }

    const readerType = createReaderType(this.#readerSchema);
    this.#resolver = readerType.createResolver(writerType);
    return this.#resolver;
  }
}

/** Serves in-memory bytes as one chunk; chunk sources pass through. */
function toChunks(
  source: ArrayBuffer | Uint8Array | ILockableStreamReadableBuffer,
): ILockableStreamReadableBuffer {
  return "readNext" in source ? source : chunksFromBytes(viewBytes(source));
}
