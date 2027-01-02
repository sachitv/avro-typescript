/**
 * Most values to make, by default, from array items that take no bytes, such as
 * nulls. All the data has is their count, so a few bytes could otherwise claim
 * enough of them to run out of memory, which ends the process.
 */
export const MAX_EMPTY_VALUES = 10_000_000;

/**
 * Claims the values of one array block for a tap that has no other limits.
 * @param left How many more values the tap may make out of no bytes.
 * @param values How many the block makes.
 * @param max How many it may make in all, for the error.
 * @returns How many are left after that.
 * @throws RangeError when there are not enough left.
 */
export function claimEmptyValues(
  left: number,
  values: number,
  max = MAX_EMPTY_VALUES,
): number {
  if (values > left) {
    throw new RangeError(
      `The data has more than ${max} values in array items that take no bytes, which is the most that one tap reads.`,
    );
  }
  return left - values;
}
