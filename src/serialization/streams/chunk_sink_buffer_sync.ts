import type { ISyncWritable } from "../buffers/buffer_sync.ts";
import type { ISyncChunkSink } from "./streams_sync.ts";

/**
 * Adapter that wraps an ISyncChunkSink to provide the ISyncWritable interface.
 * Writes are passed through to the underlying chunk sink.
 */
export class SyncChunkSinkBuffer implements ISyncWritable {
  #sink: ISyncChunkSink;
  #isClosed = false;

  /**
   * Creates a new adapter from a synchronous chunk sink.
   *
   * @param sink The chunk sink to wrap.
   */
  public constructor(sink: ISyncChunkSink) {
    this.#sink = sink;
  }

  /**
   * Appends bytes to the buffer, advancing its internal write cursor when the
   * operation succeeds.
   */
  public appendBytes(data: Uint8Array): void {
    if (this.#isClosed || data.length === 0) {
      return;
    }
    this.#sink.writeBytes(data);
  }

  /**
   * Appends a slice of bytes to the buffer.
   *
   * @param data The source bytes.
   * @param offset The starting offset in data.
   * @param length The number of bytes to write.
   */
  public appendBytesFrom(
    data: Uint8Array,
    offset: number,
    length: number,
  ): void {
    if (this.#isClosed || length === 0) {
      return;
    }
    this.#sink.writeBytesFrom(data, offset, length);
  }

  /**
   * Returns whether the buffer can continue accepting writes.
   * Chunk sinks can always accept writes until explicitly closed.
   */
  public isValid(): boolean {
    return !this.#isClosed;
  }

  /**
   * Checks if the buffer can accept appending the given number of bytes.
   *
   * @param size The number of bytes to check.
   * @returns True if the buffer can accept the append.
   */
  public canAppendMore(_size: number): boolean {
    return this.isValid();
  }

  /**
   * Closes the underlying chunk sink.
   * After calling this, further writes will be ignored.
   */
  public close(): void {
    if (!this.#isClosed) {
      this.#isClosed = true;
      this.#sink.close();
    }
  }
}
