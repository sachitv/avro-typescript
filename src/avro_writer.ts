import type { IWritableBuffer } from "./serialization/buffers/buffer.ts";
import {
  AvroFileWriter,
  type AvroWriterOptions,
} from "./serialization/avro_file_writer.ts";
import { ChunkSinkBuffer } from "./serialization/streams/chunk_sink_buffer.ts";

export type { AvroWriterOptions } from "./serialization/avro_file_writer.ts";
export type { EncoderRegistry } from "./serialization/encoders/encoder.ts";

/**
 * Interface exposed by Avro writer instances.
 */
export interface AvroWriterInstance {
  /**
   * Appends a single record to the output.
   */
  append(record: unknown): Promise<void>;

  /**
   * Manually flush pending records to a block.
   * This can be called to force writing of accumulated records before the block size threshold is reached.
   */
  flushBlock(): Promise<void>;

  /**
   * Flushes pending data and closes the writer.
   */
  close(): Promise<void>;
}

/** What to do with the destination when the writer is done with it. */
interface CloseHooks {
  /** Everything has been written. */
  close(): Promise<void>;
  /** The output is incomplete. Must not throw. */
  abort(reason: unknown): void;
}

class AvroWriterInstanceImpl implements AvroWriterInstance {
  #writer: AvroFileWriter;
  #closeHooks?: CloseHooks;
  #closing?: Promise<void>;

  constructor(writer: AvroFileWriter, closeHooks?: CloseHooks) {
    this.#writer = writer;
    this.#closeHooks = closeHooks;
  }

  async append(record: unknown): Promise<void> {
    await this.#writer.append(record);
  }

  async flushBlock(): Promise<void> {
    await this.#writer.flushBlock();
  }

  close(): Promise<void> {
    return this.#closing ??= this.#close();
  }

  async #close(): Promise<void> {
    try {
      await this.#writer.close();
      await this.#closeHooks?.close();
    } catch (error) {
      this.#closeHooks?.abort(error);
      throw error;
    }
  }
}

/**
 * Public API for writing Avro object container files to various destinations.
 *
 * The writer mirrors the structure of {@link AvroReader}, providing factory
 * helpers that adapt different buffer and stream implementations to the
 * internal {@link AvroFileWriter}.
 *
 * @example
 * ```typescript
 * const schema = {
 *   type: "record",
 *   name: "example.Event",
 *   fields: [
 *     { name: "id", type: "int" },
 *     { name: "message", type: "string" },
 *   ],
 * };
 *
 * // Write to an in-memory buffer
 * const memoryBuffer = new InMemoryWritableBuffer(new ArrayBuffer(1024));
 * const bufferWriter = AvroWriter.toBuffer(memoryBuffer, { schema });
 * await bufferWriter.append({ id: 1, message: "hello" });
 * await bufferWriter.close();
 *
 * // Write to a WritableStream (e.g., network, file)
 * const stream = new WritableStream<Uint8Array>({
 *   async write(chunk) {
 *     await someSink.write(chunk);
 *   },
 * });
 * const streamWriter = AvroWriter.toStream(stream, { schema, codec: "deflate" });
 * for (const record of records) {
 *   await streamWriter.append(record);
 * }
 * await streamWriter.close();
 * ```
 */
export class AvroWriter {
  /**
   * Creates an Avro writer from any {@link IWritableBuffer}.
   *
   * @param buffer Writable buffer that will receive the Avro container output.
   * @param options Writer configuration including schema, codec, metadata, etc.
   */
  public static toBuffer(
    buffer: IWritableBuffer,
    options: AvroWriterOptions,
  ): AvroWriterInstance {
    const writer = new AvroFileWriter(buffer, options);
    return new AvroWriterInstanceImpl(writer);
  }

  /**
   * Creates an Avro writer that emits data to a {@link WritableStream}. Closing
   * the writer closes the stream, or aborts it if not everything was written.
   * The abort is not waited for.
   *
   * @param stream Writable stream that will receive chunked Avro data.
   * @param options Writer configuration including schema, codec, metadata, etc.
   */
  public static toStream(
    stream: WritableStream<Uint8Array>,
    options: AvroWriterOptions,
  ): AvroWriterInstance {
    // Not a StreamChunkSink, as that has no way to abort the stream.
    const output = stream.getWriter();
    const buffer = new ChunkSinkBuffer({
      writeBytes: async (data) => {
        if (data.length > 0) {
          // The stream keeps what it is given, so it gets a copy.
          await output.write(new Uint8Array(data));
        }
      },
      close: async () => {
        await output.close();
        output.releaseLock();
      },
    });
    let writer: AvroFileWriter;
    try {
      writer = new AvroFileWriter(buffer, options);
    } catch (error) {
      // The options were refused, so the caller can still use the stream.
      output.releaseLock();
      throw error;
    }
    return new AvroWriterInstanceImpl(writer, {
      close: () => buffer.close(),
      abort: (reason) => {
        // Not awaited, so that the caller gets the reason, whatever the stream
        // does: aborting it could fail as well, or never finish.
        output.abort(reason).catch(() => {});
        output.releaseLock();
      },
    });
  }
}
