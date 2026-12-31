import type { ISyncWritable } from "./serialization/buffers/buffer_sync.ts";
import {
  SyncAvroFileWriter,
  type SyncAvroWriterOptions,
} from "./serialization/avro_file_writer_sync.ts";
import {
  SyncChunkSinkBuffer,
} from "./serialization/streams/chunk_sink_buffer_sync.ts";
import type { ISyncChunkSink } from "./serialization/streams/streams_sync.ts";

export type { SyncAvroWriterOptions } from "./serialization/avro_file_writer_sync.ts";

/**
 * Interface exposed by synchronous Avro writer instances.
 */
export interface SyncAvroWriterInstance {
  /** Appends a record to the Avro container. */
  append(record: unknown): void;
  /** Forces the current batch of pending records to flush into a block. */
  flushBlock(): void;
  /** Flushes pending data and closes the writer. */
  close(): void;
}

class SyncAvroWriterInstanceImpl implements SyncAvroWriterInstance {
  #writer: SyncAvroFileWriter;
  #closeHook?: () => void;

  constructor(writer: SyncAvroFileWriter, closeHook?: () => void) {
    this.#writer = writer;
    this.#closeHook = closeHook;
  }

  public append(record: unknown): void {
    this.#writer.append(record);
  }

  public flushBlock(): void {
    this.#writer.flushBlock();
  }

  public close(): void {
    // Does nothing the second time, or throws again if a write failed.
    this.#writer.close();
    if (this.#closeHook) {
      this.#closeHook();
      this.#closeHook = undefined;
    }
  }
}

/**
 * Public API for writing Avro object container files synchronously.
 */
export class SyncAvroWriter {
  /**
   * Creates a writer targeting any synchronous writable buffer.
   */
  public static toBuffer(
    buffer: ISyncWritable,
    options: SyncAvroWriterOptions,
  ): SyncAvroWriterInstance {
    const writer = new SyncAvroFileWriter(buffer, options);
    return new SyncAvroWriterInstanceImpl(writer);
  }

  /**
   * Creates a writer that pushes bytes to a synchronous stream sink. Closing
   * the writer closes the sink, but not if a write or `onBlock` failed: closing
   * it could make an incomplete file look complete. Close it yourself then.
   */
  public static toStream(
    stream: ISyncChunkSink,
    options: SyncAvroWriterOptions,
  ): SyncAvroWriterInstance {
    const adapter = new SyncChunkSinkBuffer(stream);
    const writer = new SyncAvroFileWriter(adapter, options);
    return new SyncAvroWriterInstanceImpl(writer, () => {
      adapter.close();
    });
  }
}
