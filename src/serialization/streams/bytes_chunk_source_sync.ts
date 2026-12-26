import { SyncChunkSource } from "./chunk_source_sync.ts";

/**
 * Synchronous chunk source over a Uint8Array, served in chunks of a fixed size.
 */
export class SyncBytesChunkSource extends SyncChunkSource {
  #source: Uint8Array;
  #chunkSize: number;
  #offset = 0;
  #isClosed = false;

  /**
   * Creates a source over `source`.
   *
   * @param source The source data to read from.
   * @param chunkSize The maximum chunk size to return per readNext call.
   */
  public constructor(source: Uint8Array, chunkSize: number) {
    super();
    if (chunkSize <= 0) {
      throw new RangeError("chunkSize must be positive");
    }
    this.#source = source;
    this.#chunkSize = chunkSize;
  }

  /**
   * Reads the next chunk of data from the underlying source.
   *
   * @returns The next Uint8Array chunk, or undefined at the end or once closed.
   */
  public readNext(): Uint8Array | undefined {
    if (this.#isClosed || this.#offset >= this.#source.length) {
      return undefined;
    }

    const remaining = this.#source.length - this.#offset;
    const size = Math.min(this.#chunkSize, remaining);
    const chunk = this.#source.slice(this.#offset, this.#offset + size);
    this.#offset += size;
    return chunk;
  }

  /**
   * Closes the source and prevents further reads.
   */
  public close(): void {
    this.#isClosed = true;
  }

  /**
   * @internal test helper exposing the current read offset.
   */
  public _testOnlyOffset(): number {
    return this.#offset;
  }
}
