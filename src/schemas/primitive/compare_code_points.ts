/**
 * Compares two strings by Unicode code point, the order that the specification
 * gives for strings. It is also the order of their UTF-8 bytes, except for
 * strings with half a surrogate pair, which UTF-8 cannot represent.
 *
 * JavaScript compares UTF-16 code units instead. That differs for the code
 * points from U+10000: their surrogates are units below U+E000, so such a
 * character would come before one from U+E000 to U+FFFF.
 *
 * @returns -1 if a comes before b, 1 if it comes after b, 0 if they are equal.
 */
export function compareCodePoints(a: string, b: string): number {
  const length = Math.min(a.length, b.length);
  for (let i = 0; i < length; i++) {
    const unitA = a.charCodeAt(i);
    const unitB = b.charCodeAt(i);
    if (unitA !== unitB) {
      const surrogateA = isSurrogate(unitA);
      if (surrogateA !== isSurrogate(unitB)) {
        return surrogateA ? 1 : -1;
      }
      return unitA < unitB ? -1 : 1;
    }
  }
  return Math.sign(a.length - b.length);
}

function isSurrogate(unit: number): boolean {
  return unit >= 0xd800 && unit <= 0xdfff;
}
