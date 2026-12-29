import { inflate } from "../internal/inflate.ts";
import type { Decoder } from "./decoder.ts";

/**
 * Built-in deflate decoder using modern web standards.
 *
 * Uses the 'deflate-raw' format which corresponds to RFC 1951 as specified
 * in the Avro specification (no zlib header or checksum).
 *
 * Bytes after the end of the compressed data are ignored: the specification
 * says nothing about them, but Apache Avro's Python library leaves some there.
 */
export class DeflateDecoder implements Decoder {
  /**
   * Decodes data that was compressed with the deflate algorithm.
   * @param compressedData The compressed data.
   * @returns The decompressed data.
   */
  async decode(compressedData: Uint8Array): Promise<Uint8Array> {
    if (typeof DecompressionStream === "undefined") {
      throw new Error(
        "Deflate codec not supported in this environment. DecompressionStream API required.",
      );
    }

    // Copied before the first await, because closing the reader lets others
    // overwrite the input while this is still running.
    const input = new Uint8Array(compressedData);
    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(input);
        controller.close();
      },
    });
    // Not in the `try`: a runtime that does not know the format says so.
    const decompressor = new DecompressionStream("deflate-raw");

    try {
      const decompressed = await new Response(
        stream.pipeThrough(decompressor),
      ).arrayBuffer();
      return new Uint8Array(decompressed);
    } catch (error) {
      // Some runtimes refuse bytes after the final block, which `inflate`
      // ignores. It refuses all other damage too, and then the error of the
      // runtime is the one to report. This decompresses the block a second time,
      // which only blocks with such bytes and damaged blocks need.
      try {
        return inflate(input);
      } catch {
        throw error;
      }
    }
  }
}
