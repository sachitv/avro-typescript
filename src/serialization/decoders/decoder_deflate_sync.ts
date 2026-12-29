import { inflate } from "../internal/inflate.ts";
import type { SyncDecoder } from "./decoder_sync.ts";

/**
 * Built-in sync deflate decoder, for RFC 1951 as specified in the Avro
 * specification (no zlib header or checksum).
 *
 * It uses our own code, as the web standard that `DeflateDecoder` uses,
 * `DecompressionStream`, has no synchronous form.
 */
export class DeflateDecoderSync implements SyncDecoder {
  /**
   * Decodes data that was compressed with the deflate algorithm. Bytes after
   * the end of the compressed data are ignored.
   * @param compressedData The compressed data.
   * @returns The decompressed data.
   * @throws Error when the data is invalid or ends early.
   */
  decode(compressedData: Uint8Array): Uint8Array {
    return inflate(compressedData);
  }
}
