import { getNodeZlib, type NodeZlib } from "../internal/node_zlib.ts";
import type { SyncEncoder } from "./encoder_sync.ts";

/**
 * Built-in sync deflate encoder, for RFC 1951 as specified in the Avro
 * specification (no zlib header or checksum).
 *
 * It uses `node:zlib`, which Node, Deno and Bun have. Browsers do not: the web
 * standard that `DeflateEncoder` uses has no synchronous form.
 */
export class DeflateEncoderSync implements SyncEncoder {
  #zlib: NodeZlib;

  /**
   * Creates the encoder.
   * @throws Error when the runtime has no `node:zlib`, so that a writer refuses
   * the codec before it takes any records.
   */
  constructor() {
    this.#zlib = getNodeZlib();
  }

  /**
   * Encodes data using the deflate algorithm.
   * @param uncompressedData The data to compress.
   * @returns The compressed data.
   */
  encode(uncompressedData: Uint8Array): Uint8Array {
    // Copied, as zlib returns a Buffer, whose slice() shares its memory.
    return new Uint8Array(this.#zlib.deflateRawSync(uncompressedData));
  }
}
