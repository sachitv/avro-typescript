/**
 * Rounds a long to the nearest 32-bit float, as a cast does in languages that
 * have such a type.
 *
 * `Math.fround(Number(value))` rounds twice, first to 64 bits and then to 32.
 * That can end up at the wrong neighbor for a long beyond 2 ** 53.
 */
export function longToFloat32(value: bigint): number {
  const asNumber = Number(value);
  if (Number.isSafeInteger(asNumber)) {
    return Math.fround(asNumber);
  }
  // Without its last 11 bits, a long fits in a number exactly. Setting the last
  // bit that stays, if any of those were set, keeps the value on the same side
  // of the middle between two floats.
  const lost = value & 0x7ffn;
  const kept = value >> 11n;
  return Math.fround(Number(lost === 0n ? kept : kept | 1n) * 2 ** 11);
}

/**
 * Returns a short number to write in JSON that rounds to a 32-bit float, so
 * `0.1` instead of `0.10000000149011612`.
 *
 * A float keeps six digits of any number, so a number with up to six comes back
 * as it was: `1e11` is not written as `99999997952`. An integer that needs more
 * is written in full, as in `2147483648`.
 */
export function shortenFloat32(value: number): number {
  // Nine digits are always enough for a 32-bit float.
  const maxDigits = Number.isSafeInteger(value) ? 6 : 9;
  for (let digits = 1; digits <= maxDigits; digits++) {
    const shorter = Number(value.toPrecision(digits));
    if (Object.is(Math.fround(shorter), value)) {
      return shorter;
    }
  }
  return value;
}
