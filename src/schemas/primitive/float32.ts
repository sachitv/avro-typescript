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
 * Returns the shortest number to write in JSON that rounds to a 32-bit float,
 * so `0.1` instead of `0.10000000149011612`. Integers are kept as they are.
 */
export function shortenFloat32(value: number): number {
  if (Number.isSafeInteger(value)) {
    return value;
  }
  // Nine digits are always enough for a 32-bit float.
  for (let digits = 1; digits < 9; digits++) {
    const shorter = Number(value.toPrecision(digits));
    if (Math.fround(shorter) === value) {
      return shorter;
    }
  }
  return Number(value.toPrecision(9));
}
