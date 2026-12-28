import { ChunkSource } from "./chunk_source.ts";

/**
 * A chunk source that reads from a ReadableStream.
 * This provides streaming read capabilities for large data sources.
 *
 * Key features:
 * - Stream-backed: Reads data sequentially from a ReadableStream.
 * - Memory efficient: Processes data in chunks without loading everything into memory.
 * - Web standard: Uses the Web Streams API for broad compatibility.
 *
 * @example
 * ```typescript
 * const response = await fetch('large-file.avro');
 * const stream = response.body!;
 * const source = new StreamChunkSource(stream);
 *
 * let chunk;
 * while ((chunk = await source.readNext()) !== undefined) {
 *   // Process chunk
 * }
 * ```
 */
export class StreamChunkSource extends ChunkSource {
  #reader: ReadableStreamDefaultReader<Uint8Array>;

  /**
   * Creates a new StreamChunkSource from the provided ReadableStream.
   *
   * @param stream The ReadableStream to read data from.
   */
  public constructor(stream: ReadableStream<Uint8Array>) {
    super();
    this.#reader = stream.getReader();
  }

  /**
   * Reads the next chunk of data from the stream.
   *
   * @returns A Promise that resolves to the next Uint8Array chunk, or undefined if the stream is exhausted.
   */
  public async readNext(): Promise<Uint8Array | undefined> {
    const { done, value } = await this.#reader.read();
    if (done) {
      return undefined;
    }
    if (value === undefined) {
      // Would be taken for the end of the stream, and lose the data after it.
      throw new TypeError("Expected Uint8Array chunks, got undefined");
    }
    return value;
  }

  /**
   * Lets go of the web stream, so that it can be used again. Does not cancel it.
   * A read in progress fails.
   */
  // deno-lint-ignore require-await
  public async close(): Promise<void> {
    this.#reader.releaseLock();
  }
}
