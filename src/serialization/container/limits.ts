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
   * its arrays and maps, nested ones included. A positive safe integer.
   *
   * There is no limit by default, except on array items that take up no space
   * in the file, such as nulls and records of nulls. Those can make 10 million
   * values, counting each record and each of its fields, or as many as this
   * option when it is higher. Null fields that the reader schema drops count
   * too. A wrong count in a tiny file could otherwise use up all memory.
   *
   * The records of a file that take up no space themselves have the same limit,
   * for the whole file. Going over it throws an `InvalidBlockError` before any
   * record of that block is read. Defaults that the reader schema adds to them do
   * not count.
   *
   * This does not make files from untrusted sources safe to read: a schema can
   * be made to turn little data into very many values in other ways. Read such
   * files in a process of their own, with a memory limit.
   *
   * It counts the record as written, so fields the reader schema drops count
   * too. The exception is a dropped array or map block stored with its byte
   * size: it is skipped whole, so its own items count but not those nested in
   * them. A record with more items than this, or more values in items that take
   * up no space, throws a `RangeError` when it is read.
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
