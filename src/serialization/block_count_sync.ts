import type { SyncReadableTapLike } from "./tap_sync.ts";

/**
 * Reads a sync array or map block header and returns its item count.
 *
 * Block counts are Avro longs, so this accepts every count the async block
 * readers do; an int-only read would reject valid counts whose varint is
 * wider than int32 allows. `readLength` still decodes the common short varint
 * without allocating a bigint, which matters because small nested arrays and
 * maps read two block headers per value. A negative count announces a
 * size-prefixed block, whose byte size is skipped here.
 *
 * Like the tap's own read methods, this consumes the header: the tap is left
 * positioned at the block's first item, ready for the caller to read it. A
 * non-zero count is claimed against the tap's per-record item limit, when it
 * has one, before any item is read.
 *
 * @param tap The tap positioned at a block header.
 * @param context Names the count in the RangeError raised when it is outside
 * the safe integer range.
 * @param emptyValues How many values each item makes out of no bytes. See
 * {@link SyncReadableTapLike.claimItems}.
 * @returns The number of items in the block; zero marks the end.
 */
export function readBlockCountSync(
  tap: SyncReadableTapLike,
  context: string,
  emptyValues = 0,
): number {
  let count = tap.readLength(context);
  if (count < 0) {
    tap.skipLong();
    count = -count;
  }
  if (count !== 0) {
    tap.claimItems(count, emptyValues);
  }
  return count;
}
