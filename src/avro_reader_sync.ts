import {
  SyncAvroFileParser,
  type SyncAvroFileParserOptions,
} from "./serialization/avro_file_parser_sync.ts";
import type { ParsedAvroHeader } from "./serialization/avro_file_parser.ts";
import type {
  SyncDecoderRegistry,
} from "./serialization/decoders/decoder_sync.ts";
import type { ContainerLimits } from "./serialization/container/limits.ts";
import { viewBytes } from "./serialization/internal/chunk_sources.ts";
import { syncChunksFromBytes } from "./serialization/internal/chunk_sources_sync.ts";
import type {
  ISyncStreamReadableBuffer,
} from "./serialization/streams/streams_sync.ts";

/**
 * Options shared by all SyncAvroReader factories.
 */
export interface SyncReaderSchemaOptions extends ContainerLimits {
  /** Optional reader schema used to resolve records written with a different schema. */
  readerSchema?: SyncAvroFileParserOptions["readerSchema"];
  /** Custom codec decoders. Cannot include "null" as it is built-in. */
  decoders?: SyncDecoderRegistry;
  /** Optional hook to call when closing the reader. */
  closeHook?: () => void;
}

/**
 * Options accepted by {@link SyncAvroReader.fromBuffer}.
 */
export interface SyncFromBufferOptions extends SyncReaderSchemaOptions {
  /** How many bytes to take from the input at a time. Defaults to all of them. */
  chunkSize?: number;
}

/**
 * Options accepted by {@link SyncAvroReader.fromStream}.
 */
export type SyncFromStreamOptions = SyncReaderSchemaOptions;

/**
 * Interface exposed by SyncAvroReader instances.
 */
export interface SyncAvroReaderInstance {
  /** Returns the parsed Avro file header. */
  getHeader(): ParsedAvroHeader;
  /** Closes the reader and releases any resources. */
  close(): void;
  /**
   * Returns an iterator over the Avro records. Every call returns
   * the same iterator. An error does not end it: reading on tries a failed read
   * again, and skips the rest of a block whose data was bad. If it cannot go
   * on, as with a malformed block or a failed stream, it throws again.
   */
  iterRecords(): IterableIterator<unknown>;
}

/**
 * Iterates over a parser's records, and can go on after an error. The parser's
 * own iterators finish when they throw, which would then look like the end of
 * the file.
 */
class SyncRecordIterator implements IterableIterator<unknown> {
  #parser: SyncAvroFileParser;
  #records: IterableIterator<unknown>;

  constructor(parser: SyncAvroFileParser) {
    this.#parser = parser;
    this.#records = parser.iterRecords();
  }

  next(): IteratorResult<unknown> {
    try {
      return this.#records.next();
    } catch (error) {
      this.#records = this.#parser.iterRecords();
      throw error;
    }
  }

  return(): IteratorResult<unknown> {
    return this.#records.return!();
  }

  [Symbol.iterator](): this {
    return this;
  }
}

class SyncAvroReaderInstanceImpl implements SyncAvroReaderInstance {
  #parser: SyncAvroFileParser;
  #records: SyncRecordIterator;
  #closeHook?: () => void;

  constructor(parser: SyncAvroFileParser, closeHook?: () => void) {
    this.#parser = parser;
    this.#records = new SyncRecordIterator(parser);
    this.#closeHook = closeHook;
  }

  public getHeader(): ParsedAvroHeader {
    return this.#parser.getHeader();
  }

  public iterRecords(): IterableIterator<unknown> {
    return this.#records;
  }

  public close(): void {
    const hook = this.#closeHook;
    this.#closeHook = undefined;
    if (!hook) {
      return;
    }
    try {
      hook();
    } catch {
      // Ignore close hook errors to keep shutdown best-effort.
    }
  }
}

/**
 * Public API for reading Avro object container files synchronously.
 */
export class SyncAvroReader {
  /**
   * Creates a reader over bytes in memory. They are read in place, so they must
   * not change until reading is done.
   */
  public static fromBuffer(
    bytes: ArrayBuffer | Uint8Array,
    options?: SyncFromBufferOptions,
  ): SyncAvroReaderInstance {
    return new SyncAvroReaderInstanceImpl(
      new SyncAvroFileParser(
        syncChunksFromBytes(viewBytes(bytes), options?.chunkSize),
        options,
      ),
      options?.closeHook?.bind(options),
    );
  }

  /**
   * Creates a reader from a synchronous stream buffer. The stream is read
   * forward and only the current block is kept, plus the rest of the chunk it
   * ends in. Closing the reader closes the stream, before `closeHook` runs.
   *
   * Each reader needs its own stream object, even after an earlier reader is
   * closed. To read the data again, create a new one rather than rewinding it.
   *
   * @throws Error when a reader was already created for `stream`.
   */
  public static fromStream(
    stream: ISyncStreamReadableBuffer,
    options?: SyncFromStreamOptions,
  ): SyncAvroReaderInstance {
    const closeHook = options?.closeHook?.bind(options);
    return new SyncAvroReaderInstanceImpl(
      new SyncAvroFileParser(stream, options),
      () => {
        stream.close();
        closeHook?.();
      },
    );
  }
}
