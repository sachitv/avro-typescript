import { WriteBufferError } from "../buffers/buffer_sync.ts";
import type { ISyncChunkSink } from "./streams_sync.ts";

/**
 * Synchronous chunk sink that fills a fixed-size Uint8Array, until it is full.
 */
export class SyncBytesChunkSink implements ISyncChunkSink {
  #target: Uint8Array;
  #offset = 0;
  #isClosed = false;

  /**
   * Creates a sink that fills `target`.
   *
   * @param target The target buffer to write into.
   */
  public constructor(target: Uint8Array) {
    this.#target = target;
  }

  /**
   * Writes bytes to the underlying target buffer.
   *
   * @param data The bytes to write.
   * @throws WriteBufferError If the write would exceed the buffer capacity.
   * @throws Error If the sink has been closed.
   */
  public writeBytes(data: Uint8Array): void {
    if (this.#isClosed) {
      throw new Error("Cannot write to a closed writer");
    }
    if (data.length === 0) {
      return;
    }
    if (this.#offset + data.length > this.#target.length) {
      throw new WriteBufferError(
        "Write operation exceeds buffer capacity",
        this.#offset,
        data.length,
        this.#target.length,
      );
    }
    this.#target.set(data, this.#offset);
    this.#offset += data.length;
  }

  /**
   * Writes a slice of bytes to the underlying target buffer.
   *
   * @param data The source bytes.
   * @param offset The starting offset in data.
   * @param length The number of bytes to write.
   * @throws RangeError If the source range parameters are invalid.
   * @throws WriteBufferError If the write would exceed the buffer capacity.
   * @throws Error If the sink has been closed.
   */
  public writeBytesFrom(
    data: Uint8Array,
    offset: number,
    length: number,
  ): void {
    if (this.#isClosed) {
      throw new Error("Cannot write to a closed writer");
    }
    if (length === 0) {
      return;
    }
    if (
      !Number.isInteger(offset) || !Number.isInteger(length) ||
      offset < 0 || length < 0 || offset + length > data.length
    ) {
      throw new RangeError(
        `Invalid source range offset=${offset} length=${length} for dataSize=${data.length}`,
      );
    }
    if (this.#offset + length > this.#target.length) {
      throw new WriteBufferError(
        "Write operation exceeds buffer capacity",
        this.#offset,
        length,
        this.#target.length,
      );
    }
    for (let i = 0; i < length; i++) {
      this.#target[this.#offset + i] = data[offset + i]!;
    }
    this.#offset += length;
  }

  /**
   * Closes the sink and prevents further writes.
   */
  public close(): void {
    this.#isClosed = true;
  }

  /**
   * Returns a copy of the bytes written to the underlying target buffer.
   */
  public toUint8Array(): Uint8Array {
    return this.#target.slice(0, this.#offset);
  }

  /**
   * Returns the remaining capacity of the sink.
   */
  public remaining(): number {
    return this.#target.length - this.#offset;
  }
}
