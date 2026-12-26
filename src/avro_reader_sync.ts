import {
  SyncAvroFileParser,
  type SyncAvroFileParserOptions,
  takeSyncIterationFailure,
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
   * Returns an iterator over the Avro records. Later calls return the same
   * iterator, unless it has thrown: an error ends an iterator, so the next call
   * returns a new one that reads on. A read that failed is then tried again,
   * and the rest of a block whose data was bad is skipped.
   */
  iterRecords(): IterableIterator<unknown>;
}

class SyncAvroReaderInstanceImpl implements SyncAvroReaderInstance {
  #parser: SyncAvroFileParser;
  #records: IterableIterator<unknown>;
  #closeHook?: () => void;

  constructor(parser: SyncAvroFileParser, closeHook?: () => void) {
    this.#parser = parser;
    this.#records = parser.iterRecords();
    this.#closeHook = closeHook;
  }

  public getHeader(): ParsedAvroHeader {
    return this.#parser.getHeader();
  }

  public iterRecords(): IterableIterator<unknown> {
    // A finished iterator would look like the end of the file.
    if (takeSyncIterationFailure(this.#parser)) {
      this.#records = this.#parser.iterRecords();
    }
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
