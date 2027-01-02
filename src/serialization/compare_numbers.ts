/**
 * Compares two numbers for sorting. `NaN` is equal to itself and comes after all
 * others, as in Apache's Java library. The specification does not mention it.
 *
 * @param a The first number.
 * @param b The second number.
 * @returns -1 if the first comes before the second, 1 if after, or 0.
 */
export function compareNumbers(a: number, b: number): number {
  if (a < b) {
    return -1;
  }
  if (a > b) {
    return 1;
  }
  // Equal, unless one of them is NaN.
  return a === b ? 0 : Number(Number.isNaN(a)) - Number(Number.isNaN(b));
}
