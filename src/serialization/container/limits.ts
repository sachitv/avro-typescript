/**
 * Size limits the container readers apply to lengths that come from the file.
 *
 * A reader has to hold a whole header, and a whole block, in memory. Their
 * lengths are read from the file, so a corrupt or hostile one could otherwise
 * make a reader buffer without bound.
 *
 * @module
 */

import { InvalidBlockError } from "./errors.ts";

/** Default header size limit: 16 MiB. */
export const DEFAULT_MAX_HEADER_BYTES = 16 * 1024 * 1024;

/** Default block size limit: 64 MiB. */
export const DEFAULT_MAX_BLOCK_BYTES = 64 * 1024 * 1024;

/** Limits on what a container reader holds in memory. */
export interface ContainerLimits {
  /** Largest header to accept, in bytes. Defaults to 16 MiB. */
  maxHeaderBytes?: number;
  /**
   * Largest block to accept, in bytes of (possibly compressed) data. Defaults
   * to 64 MiB. It does not bound what a compressed block expands to.
   */
  maxBlockBytes?: number;
  /**
   * Most array items and map entries to read in one record, counted over all
   * its arrays and maps, nested ones included. A positive safe integer; no
   * limit by default. Useful for untrusted files because items such as nulls
   * take no space in the file.
   *
   * It counts the record as written, so fields the reader schema drops count
   * too. The exception is a dropped array or map block stored with its byte
   * size: it is skipped whole, so its own items count but not those nested in
   * them. Reading a record over the limit throws a `RangeError`.
   */
  maxItemsPerRecord?: number;
}

/**
 * Checks a limit option.
 * @param name The option's name, for the error.
 * @param limit The option's value.
 * @returns `limit`.
 * @throws RangeError when `limit` is not a positive safe integer.
 */
export function checkLimit(name: string, limit: number): number {
  if (!Number.isSafeInteger(limit) || limit <= 0) {
    throw new RangeError(
      `${name} must be a positive safe integer, got ${limit}`,
    );
  }
  return limit;
}

/**
 * Checks a block's data length against the limit before it is buffered.
 * @param blockOffset The block's offset in the file.
 * @param byteLength The data length from the block head.
 * @param maxBlockBytes The limit.
 * @throws InvalidBlockError when the block is larger than the limit.
 */
export function assertBlockWithinLimit(
  blockOffset: number,
  byteLength: number,
  maxBlockBytes: number,
): void {
  if (byteLength > maxBlockBytes) {
    throw new InvalidBlockError(
      blockOffset,
      `${byteLength} bytes of data, more than maxBlockBytes (${maxBlockBytes})`,
    );
  }
}
