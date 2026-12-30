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
  ISyncLockableChunkSource,
} from "./serialization/streams/streams_sync.ts";

/**
 * Options shared by all SyncAvroReader factories.
 */
export interface SyncReaderSchemaOptions extends ContainerLimits {
  /** Optional reader schema used to resolve records written with a different schema. */
  readerSchema?: SyncAvroFileParserOptions["readerSchema"];
  /**
   * Custom codec decoders. Cannot include "null" as it is built-in. One for
   * "deflate" is used instead of the built-in one.
   */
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
  /**
   * Closes the reader and releases any resources. A closed reader returns no
   * more records: reading on throws, unless the iterator had already finished,
   * by reaching the end or by leaving a loop early. It then stays finished.
   */
  close(): void;
  /**
   * Returns an iterator over the Avro records. Every call returns
   * the same iterator. Once it has thrown, it throws the same error each time.
   */
  iterRecords(): IterableIterator<unknown>;
}

/**
 * Iterates over records, and once that fails, throws the same error each time.
 *
 * The parser produces records with a generator. In JavaScript, a generator
 * that throws is finished: every later `next()` returns `{ done: true }`. As
 * `iterRecords()` always returns the same iterator, a caller that tries again
 * after an error would see a normal end of file, and miss the remaining records.
 */
class SyncRecordIterator implements IterableIterator<unknown> {
  #records: IterableIterator<unknown>;
  #failure: { error: unknown } | undefined;

  constructor(records: IterableIterator<unknown>) {
    this.#records = records;
  }

  next(): IteratorResult<unknown> {
    if (this.#failure) {
      throw this.#failure.error;
    }
    try {
      return this.#records.next();
    } catch (error) {
      this.#failure = { error };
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
  #release?: () => void;
  #closed = false;

  /**
   * @param parser The parser to read with.
   * @param closeHook The caller's close hook.
   * @param release Closes the input stream. Runs before the close hook.
   */
  constructor(
    parser: SyncAvroFileParser,
    closeHook?: () => void,
    release?: () => void,
  ) {
    this.#parser = parser;
    this.#records = new SyncRecordIterator(parser.iterRecords());
    this.#closeHook = closeHook;
    this.#release = release;
  }

  public getHeader(): ParsedAvroHeader {
    return this.#parser.getHeader();
  }

  public iterRecords(): IterableIterator<unknown> {
    return this.#records;
  }

  public close(): void {
    if (this.#closed) {
      return;
    }
    // Set before the hook runs, in case the hook calls close().
    this.#closed = true;
    const steps = [
      this.#release,
      () => this.#parser.releaseLock(),
      this.#closeHook,
    ];
    this.#release = undefined;
    this.#closeHook = undefined;
    for (const step of steps) {
      try {
        step?.();
      } catch {
        // The rest of closing still has to happen.
      }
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
   * Creates a reader from a synchronous chunk source. The stream is read
   * forward and only the current block is kept, plus the rest of the chunk it
   * ends in. The reader locks the stream, so no other reader can use it until
   * this one is closed.
   *
   * Closing the reader closes the stream, unlocks it, then runs `closeHook`,
   * even if one of these fails. Closing from inside `readNext()` runs the hook
   * before the stream is unlocked. To read the same stream object again, return
   * it to its start first: the closed reader has usually read past the last
   * record it returned.
   *
   * @throws Error when `stream` is locked by another reader.
   */
  public static fromStream(
    stream: ISyncLockableChunkSource,
    options?: SyncFromStreamOptions,
  ): SyncAvroReaderInstance {
    const closeHook = options?.closeHook?.bind(options);
    return new SyncAvroReaderInstanceImpl(
      new SyncAvroFileParser(stream, options),
      closeHook,
      () => stream.close(),
    );
  }
}
