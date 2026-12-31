import { findNodeZlib } from "../internal/node_zlib.ts";
import type { Encoder } from "./encoder.ts";

/**
 * Built-in deflate encoder, for RFC 1951 as specified in the Avro specification
 * (no zlib header or checksum).
 *
 * It uses `node:zlib` where the runtime has it, as in Node, Deno and Bun, and
 * otherwise the web standard `CompressionStream`, which takes longer to set up
 * for each block. With `node:zlib`, each block is compressed on the calling
 * thread, which can do nothing else meanwhile.
 */
export class DeflateEncoder implements Encoder {
  /**
   * Encodes data using the deflate algorithm.
   * @param uncompressedData The data to compress.
   * @returns The compressed data.
   */
  async encode(uncompressedData: Uint8Array): Promise<Uint8Array> {
    const zlib = findNodeZlib();
    if (zlib) {
      // Copied, as zlib returns a Buffer, whose slice() shares its memory.
      return new Uint8Array(zlib.deflateRawSync(uncompressedData));
    }

    if (typeof CompressionStream === "undefined") {
      throw new Error(
        "Deflate codec not supported in this environment. CompressionStream API required.",
      );
    }

    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(uncompressedData);
        controller.close();
      },
    });

    const compressed = await new Response(
      stream.pipeThrough(new CompressionStream("deflate-raw")),
    ).arrayBuffer();

    return new Uint8Array(compressed);
  }
}
