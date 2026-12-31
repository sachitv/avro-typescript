import { findNodeZlib } from "../internal/node_zlib.ts";
import type { Decoder } from "./decoder.ts";

/**
 * Built-in deflate decoder, for RFC 1951 as specified in the Avro specification
 * (no zlib header or checksum).
 *
 * It uses `node:zlib` where the runtime has it, as in Node, Deno and Bun, and
 * otherwise the web standard `DecompressionStream`, which takes longer to set up
 * for each block. With `node:zlib`, each block is decompressed on the calling
 * thread, which can do nothing else meanwhile.
 */
export class DeflateDecoder implements Decoder {
  /**
   * Decodes data that was compressed with the deflate algorithm.
   * @param compressedData The compressed data.
   * @returns The decompressed data.
   * @throws TypeError when the data is invalid or ends early.
   */
  async decode(compressedData: Uint8Array): Promise<Uint8Array> {
    const zlib = findNodeZlib();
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
