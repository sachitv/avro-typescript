import {
  AvroFileParser,
  type DecoderRegistry,
  type ParsedAvroHeader,
} from "./serialization/avro_file_parser.ts";
import type { ContainerLimits } from "./serialization/container/limits.ts";
import {
  chunksFromBlob,
  chunksFromBytes,
  viewBytes,
} from "./serialization/internal/chunk_sources.ts";
import { StreamReadableBuffer } from "./serialization/streams/stream_readable_buffer.ts";

// Re-export for test utilities
export type { DecoderRegistry, ParsedAvroHeader };

/**
 * Options for reading Avro data, including schema resolution, custom decoders,
 * size limits, and close hooks.
 */
export interface ReaderSchemaOptions extends ContainerLimits {
  /** Optional reader schema used to resolve records written with a different schema. */
  readerSchema?: unknown;
  /** Custom codec decoders. Cannot include "null" or "deflate" as they are built-in. */
  decoders?: DecoderRegistry;
  /**
   * Optional hook to call when closing the reader. It may return the promise
   * from `close()`, but must not otherwise wait for it: `close()` waits for the
   * hook to finish.
   */
  closeHook?: () => Promise<void> | void;
}

/**
 * Options for URL-based reading.
 */
export interface FromUrlOptions extends ReaderSchemaOptions {
  /** Custom fetch init options (optional) */
  fetchInit?: RequestInit;
}

/**
 * Options for stream-based reading.
 */
export type FromStreamOptions = ReaderSchemaOptions;

/**
 * Options for buffer- or blob-based reading.
 */
export interface FromBufferOptions extends ReaderSchemaOptions {
  /**
   * How many bytes to take from the input at a time. Defaults to all of them
   * for a buffer, which is read in place, and to 1 MiB for a Blob, which is
   * loaded one chunk at a time.
   */
  chunkSize?: number;
}

/**
 * Interface for Avro reader instances that provide access to header and records.
 */
export interface AvroReaderInstance {
  /**
   * Gets the parsed Avro file header with proper typing.
   *
   * @returns Promise that resolves to the parsed header information.
   */
  getHeader(): Promise<ParsedAvroHeader>;

  /**
   * Closes the reader and releases any resources. A closed reader returns no
   * more records: reading on throws, unless the iterator had already finished,
   * by reaching the end or by leaving a loop early. It then stays finished.
   */
  close(): Promise<void>;

  /**
   * Returns an async iterator over the records. Every call returns
   * the same iterator. Once it has thrown, it throws the same error each time.
   */
  iterRecords(): AsyncIterableIterator<unknown>;
}

type CloseHook = () => Promise<void> | void;

/**
 * Takes the caller's close hook, still to be called on the options it came
 * from. Done before anything else when opening a reader, in case the caller
 * reuses the options with another hook.
 */
function takeCloseHook(
  options?: Pick<FromBufferOptions, "closeHook">,
): CloseHook | undefined {
  return options?.closeHook?.bind(options);
}

/**
 * Iterates over records, and once that fails, throws the same error each time.
 *
 * The parser produces records with an async generator. In JavaScript, a generator
 * that throws is finished: every later `next()` returns `{ done: true }`. As
 * `iterRecords()` always returns the same iterator, a caller that tries again
 * after an error would see a normal end of file, and miss the remaining records.
 */
class RecordIterator implements AsyncIterableIterator<unknown> {
  #records: AsyncIterableIterator<unknown>;
  #failure: { error: unknown } | undefined;

  constructor(records: AsyncIterableIterator<unknown>) {
    this.#records = records;
  }

  async next(): Promise<IteratorResult<unknown>> {
    try {
      const result = await this.#records.next();
      // Checked after reading, as an earlier call may have failed meanwhile.
      if (!this.#failure) {
        return result;
      }
    } catch (error) {
      this.#failure = { error };
    }
    throw this.#failure.error;
  }

  return(): Promise<IteratorResult<unknown>> {
    return this.#records.return!();
  }

  [Symbol.asyncIterator](): this {
    return this;
  }
}

/**
 * Internal implementation of AvroReaderInstance that wraps AvroFileParser.
 */
class AvroReaderInstanceImpl implements AvroReaderInstance {
  #parser: AvroFileParser;
  #recordIterator: RecordIterator;
  #closeHook: CloseHook | undefined;
  #release: (() => Promise<void>) | undefined;
  #closing: Promise<void> | undefined;

  /**
   * @param parser The parser to read with.
   * @param closeHook The caller's close hook.
   * @param release Unlocks the input stream, and for a URL cancels the rest of
   * the download. Runs before the close hook, so the hook can use the stream.
   */
  constructor(
    parser: AvroFileParser,
    closeHook?: CloseHook,
    release?: () => Promise<void>,
  ) {
    this.#parser = parser;
    this.#recordIterator = new RecordIterator(parser.iterRecords());
    this.#closeHook = closeHook;
    this.#release = release;
  }

  async getHeader(): Promise<ParsedAvroHeader> {
    return await this.#parser.getHeader();
  }

  iterRecords(): AsyncIterableIterator<unknown> {
    return this.#recordIterator;
  }

  close(): Promise<void> {
    if (this.#closing) {
      return this.#closing;
    }
    // Set before the hook runs, so a hook that calls close() gets this promise.
    let finish!: () => void;
    this.#closing = new Promise((resolve) => {
      finish = resolve;
    });
    void this.#runCloseHook().then(finish);
    return this.#closing;
  }

  async #runCloseHook(): Promise<void> {
    try {
      const released = this.#release?.();
      // Not after an await, so that reading fails as soon as close() is called.
      this.#parser.releaseLock();
      await released;
      const result = this.#closeHook?.();
      // A hook such as `() => reader.close()` returns the promise that is
      // waiting for it, so waiting in turn would never end.
      if (result !== this.#closing) {
        await result;
      }
    } catch {
      // Ignore close hook errors
    } finally {
      this.#release = undefined;
      this.#closeHook = undefined;
    }
  }
}

/**
 * Public API for reading Avro object container files from various sources.
 *
 * This class provides static factory methods for creating Avro readers from
 * different data sources while maintaining a consistent interface.
 *
 * @example
 * ```typescript
 * const readerSchema = {
 *   type: "record",
 *   name: "test.Weather",
 *   fields: [
 *     { name: "station", type: "string" },
 *     { name: "temp", type: "int" },
 *   ],
 * };
 *
 * // Read from a buffer (for example when the Avro file is already in memory)
 * const bufferReader = AvroReader.fromBuffer(buffer, { readerSchema });
 * for await (const record of bufferReader.iterRecords()) {
 *   console.log(record);
 * }
 *
 * // Read from a blob (e.g., file input)
 * const blobReader = AvroReader.fromBlob(blob, { readerSchema });
 * for await (const record of blobReader.iterRecords()) {
 *   console.log(record);
 * }
 *
 * // Read from a URL as it downloads, holding one block at a time
 * const urlReader = await AvroReader.fromUrl("data.avro", { readerSchema });
 * for await (const record of urlReader.iterRecords()) {
 *   console.log(record);
 * }
 *
 * // Read from a stream, refusing blocks over 1 MiB
 * const streamReader = AvroReader.fromStream(stream, {
 *   maxBlockBytes: 1024 * 1024,
 *   readerSchema,
 * });
 * for await (const record of streamReader.iterRecords()) {
 *   console.log(record);
 * }
 * ```
 */
export class AvroReader {
  /**
   * Creates an Avro reader over bytes in memory. They are read in place, so
   * they must not change until reading is done.
   *
   * @param bytes The Avro file.
   * @param options Configuration options for reading.
   * @returns AvroReaderInstance that provides access to header and records.
   */
  public static fromBuffer(
    bytes: ArrayBuffer | Uint8Array,
    options?: FromBufferOptions,
  ): AvroReaderInstance {
    return new AvroReaderInstanceImpl(
      new AvroFileParser(
        chunksFromBytes(viewBytes(bytes), options?.chunkSize),
        options,
      ),
      takeCloseHook(options),
    );
  }

  /**
   * Creates an Avro reader from a Blob, loading one chunk of it at a time.
   *
   * @param blob The blob containing Avro data.
   * @param options Configuration options for reading.
   * @returns AvroReaderInstance that provides access to header and records.
   */
  public static fromBlob(
    blob: Blob,
    options?: FromBufferOptions,
  ): AvroReaderInstance {
    return new AvroReaderInstanceImpl(
      new AvroFileParser(chunksFromBlob(blob, options?.chunkSize), options),
      takeCloseHook(options),
    );
  }

  /**
   * Creates an Avro reader from a URL, reading the response as it downloads
   * (see {@link AvroReader.fromStream}). Closing the reader stops it, and
   * cancels whatever has not been downloaded yet.
   *
   * Close the reader after an error too, since the download stays open until
   * then.
   *
   * @param url The URL to fetch Avro data from.
   * @param options Configuration options for URL reading.
   * @returns Promise that resolves to AvroReaderInstance providing access to header and records.
   */
  public static async fromUrl(
    url: string,
    options?: FromUrlOptions,
  ): Promise<AvroReaderInstance> {
    const closeHook = takeCloseHook(options);
    const response = await fetch(url, options?.fetchInit);
    if (!response.ok) {
      // Otherwise the unread body keeps the connection open.
      void cancelQuietly(response.body);
      throw new Error(
        `Failed to fetch ${url}: ${response.status} ${response.statusText}`,
      );
    }

    if (!response.body) {
      throw new Error(`Response body is null for ${url}`);
    }

    const stream = response.body;
    try {
      return openStream(stream, options, closeHook, () => {
        // Not awaited: when the response was cloned, cancelling one copy waits
        // for the other.
        void cancelQuietly(stream);
      });
    } catch (error) {
      // The options were refused.
      void cancelQuietly(stream);
      throw error;
    }
  }

  /**
   * Creates an Avro reader from a ReadableStream.
   *
   * The stream is read forward and only the current block is kept, plus the
   * rest of the chunk it ends in, so files larger than memory can be read.
   * Closing the reader releases its lock on the stream, before `closeHook`
   * runs, but does not cancel the stream. Finish reading before closing: a
   * closed reader returns no more records.
   *
   * @param stream The readable stream containing Avro data.
   * @param options Configuration options for stream reading.
   * @returns AvroReaderInstance that provides access to header and records.
   */
  public static fromStream(
    stream: ReadableStream,
    options?: FromStreamOptions,
  ): AvroReaderInstance {
    return openStream(stream, options, takeCloseHook(options));
  }
}

/**
 * Opens a reader over `stream`. Closing it releases the lock on the stream,
 * then runs `afterRelease`, then `closeHook`.
 */
function openStream(
  stream: ReadableStream,
  options?: FromStreamOptions,
  closeHook?: CloseHook,
  afterRelease?: () => void,
): AvroReaderInstance {
  const source = new StreamReadableBuffer(stream);
  let parser: AvroFileParser;
  try {
    parser = new AvroFileParser(source, options);
  } catch (error) {
    // The options were refused. This releases the lock before it returns.
    source.close();
    throw error;
  }
  return new AvroReaderInstanceImpl(parser, closeHook, async () => {
    try {
      await source.close();
    } catch {
      // The rest of closing still has to happen.
    }
    afterRelease?.();
  });
}

/** Cancels a stream that will not be read any further, ignoring errors. */
async function cancelQuietly(stream: ReadableStream | null): Promise<void> {
  try {
    await stream?.cancel();
  } catch {
    // Nothing more is read from the stream, so this error does not matter.
  }
}
