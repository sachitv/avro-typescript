import type { Resolver } from "../schemas/resolver.ts";
import type { Type } from "../schemas/type.ts";
import { MAGIC_BYTES } from "./avro_constants.ts";
import type { AvroHeader, ParsedAvroHeader } from "./avro_file_parser.ts";
import type {
  SyncDecoder,
  SyncDecoderRegistry,
} from "./decoders/decoder_sync.ts";
import { NullDecoderSync } from "./decoders/decoder_null_sync.ts";
import { DirectSyncReadableTap } from "./direct_tap_sync.ts";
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
import { viewBytes } from "./internal/chunk_sources.ts";
import { syncChunksFromBytes } from "./internal/chunk_sources_sync.ts";
import { SyncForwardReader } from "./internal/forward_reader_sync.ts";
import { isUint8Array } from "./internal/is_uint8_array.ts";
import { createReaderType, createWriterType } from "./internal/schema_types.ts";
import type { ISyncLockableStreamReadableBuffer } from "./streams/streams_sync.ts";

/**
 * Options for configuring the synchronous Avro file parser.
 */
export interface SyncAvroFileParserOptions extends ContainerLimits {
  /** Optional reader schema used when resolving writer data to a different schema. */
  readerSchema?: unknown;
  /** Custom codec decoders. Cannot include "null" as it is built-in. */
  decoders?: SyncDecoderRegistry;
}

/** The cached header, with the decoder its codec selects. */
type AvroHeaderWithDecoder = AvroHeader & { decoder: SyncDecoder };

/**
 * Parser for Avro object container files that operates purely synchronously.
 * It is the synchronous port of {@link AvroFileParser}; keep the two in step.
 */
export class SyncAvroFileParser {
  #reader: SyncForwardReader;
  #header: AvroHeaderWithDecoder | undefined;
  #headerParser: HeaderParser;
  #maxBlockBytes: number;
  #maxItemsPerRecord: number | undefined;
  #readerSchema: unknown;
  #resolver: Resolver | undefined;
  #decoders: SyncDecoderRegistry;
  #builtInDecoders: SyncDecoderRegistry;

  /**
   * Creates a parser that reads `source` forward, once.
   *
   * @param source The file's bytes, which must not change while they are read,
   * or its chunks in order. The caller closes a chunk source.
   * @param options Configuration options for parsing.
   * @throws RangeError when a limit is not a positive safe integer.
   * @throws Error when the chunk source is locked by another parser; see
   * {@link SyncAvroFileParser.releaseLock}.
   */
  public constructor(
    source: ArrayBuffer | Uint8Array | ISyncLockableStreamReadableBuffer,
    options?: SyncAvroFileParserOptions,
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
      "null": new NullDecoderSync(),
    };
    const customDecoders = options?.decoders ?? {};
    assertNoBuiltInOverride(this.#builtInDecoders, customDecoders);
    this.#decoders = { ...customDecoders };

    // Last, so that options refused above leave the source free to use again.
    this.#reader = new SyncForwardReader(toChunks(source));
  }

  /**
   * Gets the parsed Avro file header with proper typing.
   *
   * @returns The parsed header information.
   * @throws AvroContainerError if the file is not a valid Avro file.
   */
  public getHeader(): ParsedAvroHeader {
    const header = this.#readHeader();
    return {
      magic: header.magic,
      meta: header.meta,
      sync: header.sync,
    };
  }

  /**
   * Iterates synchronously over every record in the Avro file.
   *
   * As with the asynchronous reader, decoding
   * recurses once per level of nesting, so values nested thousands of levels
   * deep (e.g. very long recursive linked lists) can exceed the JavaScript
   * call stack and throw a `RangeError`.
   *
   * Every iterator continues from the parser's one position in the file, so
   * use one at a time; overlapping iterators are not supported. A new iterator
   * starts at the next unread block, so stopping partway through a block skips
   * that block's remaining records.
   *
   * @returns IterableIterator that yields each record.
   * @throws AvroContainerError if the file is corrupted or ends early.
   */
  public *iterRecords(): IterableIterator<unknown> {
    const { schemaType, sync, decoder } = this.#readHeader();
    const reader = this.#reader;
    // First, so that a closed parser does not report a reader schema problem.
    reader.assertNotReleased();
    const resolver = this.#getResolver(schemaType);

    while (reader.ensure(1)) {
      const { offset, count, data } = this.#readBlock(sync, decoder);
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
  #readBlock(
    sync: Uint8Array,
    decoder: SyncDecoder,
  ): { offset: number; count: number; data: Uint8Array } {
    const reader = this.#reader;
    const blockOffset = reader.offset;
    const head = this.#readBlockHead(blockOffset);
    assertBlockWithinLimit(blockOffset, head.byteLength, this.#maxBlockBytes);

    const dataEnd = head.headLength + head.byteLength;
    const blockLength = dataEnd + SYNC_SIZE;
    if (!reader.ensure(blockLength)) {
      throw this.#truncated(`the block at offset ${blockOffset}`);
    }
    const block = reader.peek(blockLength);
    // Consumed first, so iterating the parser again after a mismatch
    // skips the block.
    reader.consume(blockLength);
    if (!matchesSync(block, dataEnd, sync)) {
      throw new SyncMismatchError(blockOffset);
    }

    const data = this.#decode(
      decoder,
      block.subarray(head.headLength, dataEnd),
    );
    return { offset: blockOffset, count: head.count, data };
  }

  /**
   * Decompresses a block. The result is a copy that nothing else can change:
   * records are read from it later, and bytes values are views of it.
   */
  #decode(decoder: SyncDecoder, block: Uint8Array): Uint8Array {
    // `block` is a view of the source's buffer. Closing the reader lets others
    // overwrite that buffer, even while a decoder is running. A custom decoder
    // may cache what it makes of its input, so it gets its own copy. A built-in
    // one keeps nothing, and its result is dropped below if that happened.
    const isBuiltIn = Object.values(this.#builtInDecoders).includes(decoder);
    const input = isBuiltIn ? block : new Uint8Array(block);
    let decoded: Uint8Array;
    try {
      decoded = decoder.decode(input);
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

  /** Reads the header once and caches it. */
  #readHeader(): AvroHeaderWithDecoder {
    return this.#header ??= this.#parseHeader();
  }

  /**
   * Parses the header, reading chunks until it is complete. Bytes that arrived
   * past its end stay in the reader for the first block.
   */
  #parseHeader(): AvroHeaderWithDecoder {
    const reader = this.#reader;
    const headerParser = this.#headerParser;
    let parsed = headerParser.parse(reader.peek(reader.length));
    while (isNeedMore(parsed)) {
      if (!reader.ensure(parsed.minBytes ?? reader.length + 1)) {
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
  #readBlockHead(blockOffset: number): BlockHead {
    const reader = this.#reader;
    while (true) {
      const available = Math.min(reader.length, MAX_BLOCK_HEAD_BYTES);
      const head = parseBlockHead(reader.peek(available), blockOffset);
      if (!isNeedMore(head)) {
        return head;
      }
      if (!reader.ensure(available + 1)) {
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
  source: ArrayBuffer | Uint8Array | ISyncLockableStreamReadableBuffer,
): ISyncLockableStreamReadableBuffer {
  return "readNext" in source ? source : syncChunksFromBytes(viewBytes(source));
}
