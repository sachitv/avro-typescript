/**
 * Interface for custom synchronous Avro codec decoders.
 */
export interface SyncDecoder {
  /**
   * Decompresses the compressed block synchronously.
   *
   * `compressedData` may be a view into a larger buffer, so use its
   * `byteOffset` and `byteLength` with `compressedData.buffer`. It must not be
   * modified, transferred or kept.
   *
   * @param compressedData The compressed block data.
   * @returns The decompressed bytes.
   */
  decode(compressedData: Uint8Array): Uint8Array;
}

/**
 * Registry mapping codec names to synchronous decoder implementations.
 */
export type SyncDecoderRegistry = Record<string, SyncDecoder>;
