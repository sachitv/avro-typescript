import { deflate } from "../internal/deflate.ts";
import type { SyncEncoder } from "./encoder_sync.ts";

/**
 * Built-in sync deflate encoder, for RFC 1951 as specified in the Avro
 * specification (no zlib header or checksum).
 *
 * It uses our own code, as the web standard that `DeflateEncoder` uses,
 * `CompressionStream`, has no synchronous form. Its output is somewhat larger.
 */
export class DeflateEncoderSync implements SyncEncoder {
  /**
   * Encodes data using the deflate algorithm.
   * @param uncompressedData The data to compress.
   * @returns The compressed data.
   */
  encode(uncompressedData: Uint8Array): Uint8Array {
    return deflate(uncompressedData);
  }
}
