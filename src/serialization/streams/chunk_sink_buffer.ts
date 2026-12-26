import type { IWritableBuffer } from "../buffers/buffer.ts";
import type { IChunkSink } from "./streams.ts";

/**
 * Adapter that wraps an IChunkSink to provide IWritableBuffer interface.
 * This collects writes and forwards them to the chunk sink.
 *
 * Bytes are forwarded as-is; the wrapped chunk sink is responsible for
 * copying anything it keeps, per the `IChunkSink.writeBytes`
 * contract (`StreamChunkSink` always enqueues a copy).
 */
export class ChunkSinkBuffer implements IWritableBuffer {
  #sink: IChunkSink;
  #isClosed = false;

  /**
   * Creates a new adapter from a chunk sink.
   *
   * @param sink The chunk sink to wrap.
   */
  public constructor(sink: IChunkSink) {
    this.#sink = sink;
  }

  /**
   * Appends bytes to the buffer, advancing its internal write cursor when the
   * operation succeeds.
   */
  public async appendBytes(data: Uint8Array): Promise<void> {
    if (this.#isClosed) {
      return;
    }
    await this.#sink.writeBytes(data);
  }

  /**
   * Returns whether the buffer can continue accepting writes.
   * Chunk sinks can always accept writes until explicitly closed.
   */
  // deno-lint-ignore require-await
  public async isValid(): Promise<boolean> {
    return !this.#isClosed;
  }

  /**
   * Checks if the buffer can accept appending the given number of bytes.
   * @param size The number of bytes to check.
   * @returns True if the buffer can accept the append.
   */
  public async canAppendMore(_size: number): Promise<boolean> {
    return await this.isValid();
  }

  /**
   * Closes the underlying chunk sink.
   * After calling this, further writes will be ignored.
   */
  public async close(): Promise<void> {
    if (!this.#isClosed) {
      this.#isClosed = true;
      await this.#sink.close();
    }
  }
}
