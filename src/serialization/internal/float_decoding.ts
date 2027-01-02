/**
 * The power of two that scales the fraction of a double, by its exponent bits.
 * Only ever read. Looking one up is faster than working it out per value.
 *
 * Exponent bits of 0 mean a subnormal number, which has the scale of 1.
 */
const FRACTION_SCALES: Readonly<Float64Array> = Float64Array.from(
  { length: 2047 },
  (_, exponent) => 2 ** (Math.max(exponent, 1) - 1075),
);

/** Reads four bytes, which must exist, as a little-endian int32. */
function int32At(buf: Uint8Array, pos: number): number {
  return buf[pos]! | buf[pos + 1]! << 8 | buf[pos + 2]! << 16 |
    buf[pos + 3]! << 24;
}

/**
 * Decodes an IEEE 754 float as `DataView.getFloat32` does, mostly without one.
 * All steps are exact, as a double holds every float.
 */
export function floatAt(buf: Uint8Array, pos: number): number {
  const bits = int32At(buf, pos);
  const exponent = bits >>> 23 & 0xff;
  const fraction = bits & 0x7fffff;
  if (exponent === 0xff) {
    // Infinity or NaN. Only a view keeps the other bits of a NaN, except that V8
    // can set the quiet bit.
    return new DataView(buf.buffer, buf.byteOffset + pos, 4)
      .getFloat32(0, true);
  }
  let value: number;
  if (exponent === 0) {
    value = fraction * 2 ** -149;
  } else {
    value = (fraction + 2 ** 23) * FRACTION_SCALES[exponent + 925]!;
  }
  return bits < 0 ? -value : value;
}

/**
 * Decodes an IEEE 754 double as `DataView.getFloat64` does, mostly without one.
 * All steps are exact: the fraction is an integer below 2^53, and it is scaled
 * by a power of two to a value that is itself a double.
 */
export function doubleAt(buf: Uint8Array, pos: number): number {
  const high = int32At(buf, pos + 4);
  const exponent = high >>> 20 & 0x7ff;
  const fraction = (high & 0xfffff) * 2 ** 32 + (int32At(buf, pos) >>> 0);
  if (exponent === 0x7ff) {
    // Infinity or NaN. Only a view keeps the other bits of a NaN, except that V8
    // can set the quiet bit.
    return new DataView(buf.buffer, buf.byteOffset + pos, 8)
      .getFloat64(0, true);
  }
  let value: number;
  if (exponent === 0) {
    value = fraction * FRACTION_SCALES[0]!;
  } else {
    value = (fraction + 2 ** 52) * FRACTION_SCALES[exponent]!;
  }
  return high < 0 ? -value : value;
}
