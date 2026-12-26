import type { SyncDecoder } from "./decoder_sync.ts";

/**
 * Built-in sync null decoder (no compression).
 */
export class NullDecoderSync implements SyncDecoder {
  /**
   * Returns a copy of the data, so that later changes to the input, which may
   * be a view of a reused buffer, do not reach the records read from it.
   * @param compressedData The input data.
   * @returns The decoded (uncompressed) data.
   */
  decode(compressedData: Uint8Array): Uint8Array {
    return new Uint8Array(compressedData);
  }
}
