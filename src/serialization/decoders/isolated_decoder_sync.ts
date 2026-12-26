import { isUint8Array } from "../internal/is_uint8_array.ts";
import type { SyncDecoder } from "./decoder_sync.ts";

/**
 * Runs a custom decoder on its own copy of each block, and returns a copy of
 * what it makes. The decoder may then keep, change or reuse those arrays
 * without affecting the records, and nothing else can change its input.
 *
 * This is the synchronous port of `IsolatedDecoder`; keep the two in step.
 *
 * The built-in decoders do not need this: they return bytes of their own.
 */
export class SyncIsolatedDecoder implements SyncDecoder {
  #decoder: SyncDecoder;

  /**
   * Creates a decoder that wraps a custom one.
   *
   * @param decoder The custom decoder to run.
   */
  constructor(decoder: SyncDecoder) {
    this.#decoder = decoder;
  }

  /**
   * Decompresses a block.
   * @throws TypeError when the decoder returns something other than a
   * `Uint8Array`.
   */
  decode(compressedData: Uint8Array): Uint8Array {
    // The input is a view of the source's buffer, which others may overwrite if
    // the decoder closes the reader.
    const data = this.#decoder.decode(new Uint8Array(compressedData));
    // Copying anything else could make zeros, which would read as records.
    if (!isUint8Array(data)) {
      throw new TypeError("The decoder must return a Uint8Array");
    }
    // Copied because the decoder may reuse this array for another block.
    return new Uint8Array(data);
  }
}
