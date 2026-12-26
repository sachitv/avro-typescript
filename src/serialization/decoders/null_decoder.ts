import type { Decoder } from "./decoder.ts";

/**
 * Built-in null decoder (no compression).
 */
export class NullDecoder implements Decoder {
  /**
   * Returns a copy of the data, so that later changes to the input, which may
   * be a view of a reused buffer, do not reach the records read from it.
   * @param compressedData The data to decode.
   * @returns The decoded (uncompressed) data.
   */
  decode(compressedData: Uint8Array): Promise<Uint8Array> {
    return Promise.resolve(new Uint8Array(compressedData));
  }
}
