import { findZlibInNode } from "../internal/node_zlib.ts";
import type { Decoder } from "./decoder.ts";

/**
 * Built-in deflate decoder, for RFC 1951 as specified in the Avro specification
 * (no zlib header or checksum).
 *
 * It uses the web standard `DecompressionStream`. Only in Node, where that takes
 * long to set up for each block, it uses `node:zlib`. Each block is then
 * decompressed on the calling thread, which can do nothing else meanwhile.
 *
 * Known difference: in Node, extra bytes after the compressed data are ignored,
 * as the synchronous decoder does everywhere. In other runtimes they are an
 * error.
 */
export class DeflateDecoder implements Decoder {
  /**
   * Decodes data that was compressed with the deflate algorithm.
   * @param compressedData The compressed data.
   * @returns The decompressed data.
   * @throws TypeError when the data is invalid or ends early.
   */
  async decode(compressedData: Uint8Array): Promise<Uint8Array> {
    const zlib = findZlibInNode();
    if (zlib) {
      try {
        // Copied, as zlib returns a Buffer, whose slice() shares its memory.
        return new Uint8Array(zlib.inflateRawSync(compressedData));
      } catch (cause) {
        // The class of error that a DecompressionStream has for this.
        throw new TypeError((cause as Error).message, { cause });
      }
    }

    if (typeof DecompressionStream === "undefined") {
      throw new Error(
        "Deflate codec not supported in this environment. DecompressionStream API required.",
      );
    }

    const stream = new ReadableStream({
      start(controller) {
        // Copied because closing the reader lets others overwrite the input while
        // this is still running.
        controller.enqueue(new Uint8Array(compressedData));
        controller.close();
      },
    });

    const decompressed = await new Response(
      stream.pipeThrough(new DecompressionStream("deflate-raw")),
    ).arrayBuffer();

    return new Uint8Array(decompressed);
  }
}
