import { getNodeZlib } from "../internal/node_zlib.ts";
import type { SyncDecoder } from "./decoder_sync.ts";

/**
 * Built-in sync deflate decoder, for RFC 1951 as specified in the Avro
 * specification (no zlib header or checksum).
 *
 * It uses `node:zlib`, which Node, Deno and Bun have. Browsers do not: the web
 * standard that `DeflateDecoder` uses has no synchronous form.
 */
export class DeflateDecoderSync implements SyncDecoder {
  /**
   * Decodes data that was compressed with the deflate algorithm. Bytes after
   * the end of the compressed data are ignored.
   * @param compressedData The compressed data.
   * @returns The decompressed data.
   * @throws Error when the data is invalid or ends early, or when the runtime
   * has no `node:zlib`.
   */
  decode(compressedData: Uint8Array): Uint8Array {
    // Copied, as zlib returns a Buffer, whose slice() shares its memory.
    return new Uint8Array(getNodeZlib().inflateRawSync(compressedData));
  }
}
