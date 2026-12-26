import { isUint8Array } from "../internal/is_uint8_array.ts";
import type { Decoder } from "./decoder.ts";

/**
 * Runs a custom decoder on its own copy of each block, and returns a copy of
 * what it makes. The decoder may then keep, change or reuse those arrays
 * without affecting the records, and nothing else can change its input.
 *
 * The built-in decoders do not need this: they return bytes of their own.
 */
export class IsolatedDecoder implements Decoder {
  #decoder: Decoder;

  /**
   * Creates a decoder that wraps a custom one.
   *
   * @param decoder The custom decoder to run.
   */
  constructor(decoder: Decoder) {
    this.#decoder = decoder;
  }

  /**
   * Decompresses a block.
   * @throws TypeError when the decoder returns something other than a
   * `Uint8Array`.
   */
  async decode(compressedData: Uint8Array): Promise<Uint8Array> {
    // The input is a view of the source's buffer, which others may overwrite if
    // the reader is closed while the decoder is still running.
    const data = await this.#decoder.decode(new Uint8Array(compressedData));
    // Copying anything else could make zeros, which would read as records.
    if (!isUint8Array(data)) {
      throw new TypeError("The decoder must return a Uint8Array");
    }
    // Copied at once, as the decoder may reuse this array for another reader.
    return new Uint8Array(data);
  }
}
