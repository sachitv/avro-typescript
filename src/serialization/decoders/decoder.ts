/**
 * Interface for custom Avro codec decoders.
 */
export interface Decoder {
  /**
   * Decompresses the given data using the codec's algorithm.
   *
   * `compressedData` may be a view into a larger buffer, so use its
   * `byteOffset` and `byteLength` with `compressedData.buffer`. It must not be
   * modified or transferred, and is only valid until the returned promise
   * settles.
   *
   * Return a new array from each call if readers share this decoder. Decodes can
   * overlap, so one that reuses its output may overwrite another's result.
   *
   * @param compressedData The compressed data from the Avro file block
   * @returns Promise that resolves to the decompressed data
   */
  decode(compressedData: Uint8Array): Promise<Uint8Array>;
}

/**
 * Registry of codec name to decoder implementation.
 */
export type DecoderRegistry = Record<string, Decoder>;
