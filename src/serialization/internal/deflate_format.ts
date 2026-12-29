/**
 * What the compressor and the decompressor of the synchronous "deflate" codec
 * share: the numbers and the fixed codes of RFC 1951.
 *
 * @module
 */

/** How far back a match may start. */
export const WINDOW_SIZE = 32768;

/** The longest code of a Huffman code, in bits. */
export const MAX_CODE_BITS = 15;

/** The symbol that ends a compressed block. Those below it are literal bytes. */
export const END_OF_BLOCK = 256;

/** The symbol of the shortest match. Longer ones have the symbols after it. */
export const FIRST_LENGTH_SYMBOL = 257;

/** The type of a block that is not compressed. */
export const STORED_BLOCK = 0;
/** The type of a block with the Huffman codes that the format defines. */
export const FIXED_BLOCK = 1;
/** The type of a block that starts with its own Huffman codes. */
export const DYNAMIC_BLOCK = 2;

// The tables of section 3.2.5. A symbol stands for the lengths (or distances)
// from its base on, and the extra bits after the symbol are added to the base.

/** The shortest match that each length symbol stands for. */
// deno-fmt-ignore
export const LENGTH_BASES: readonly number[] = [
  3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31,
  35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258,
];
/** How many extra bits follow each length symbol. */
// deno-fmt-ignore
export const LENGTH_EXTRA_BITS: readonly number[] = [
  0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2,
  3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
/** The shortest distance that each distance symbol stands for. */
// deno-fmt-ignore
export const DISTANCE_BASES: readonly number[] = [
  1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769,
  1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
/** How many extra bits follow each distance symbol. */
// deno-fmt-ignore
export const DISTANCE_EXTRA_BITS: readonly number[] = [
  0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8,
  9, 9, 10, 10, 11, 11, 12, 12, 13, 13,
];

/** The code lengths of the literals in a fixed block (section 3.2.6). */
export const FIXED_LITERAL_LENGTHS: Uint8Array = new Uint8Array(288)
  .fill(8, 0, 144)
  .fill(9, 144, 256)
  .fill(7, 256, 280)
  .fill(8, 280);
/** The code lengths of the distances in a fixed block. */
export const FIXED_DISTANCE_LENGTHS: Uint8Array = new Uint8Array(32).fill(5);

/** Counts how many codes there are of each length. Unused symbols have none. */
export function countLengths(lengths: Uint8Array): Uint16Array {
  const counts = new Uint16Array(MAX_CODE_BITS + 1);
  for (const length of lengths) {
    counts[length]!++;
  }
  counts[0] = 0;
  return counts;
}

/**
 * Gives each symbol its Huffman code, from the lengths of the codes (section
 * 3.2.2). A length of zero means that the symbol is not used.
 *
 * The bits of the codes are in reverse, as a code is stored with its first bit
 * lowest, unlike all other numbers.
 */
export function assignCodes(lengths: Uint8Array): Uint16Array {
  const counts = countLengths(lengths);
  // The next code of each length. The first one follows the last shorter code.
  const next = new Uint16Array(MAX_CODE_BITS + 1);
  for (let length = 1; length <= MAX_CODE_BITS; length++) {
    next[length] = (next[length - 1]! + counts[length - 1]!) << 1;
  }

  const codes = new Uint16Array(lengths.length);
  for (let symbol = 0; symbol < lengths.length; symbol++) {
    const length = lengths[symbol]!;
    if (length > 0) {
      codes[symbol] = reverseBits(next[length]!++, length);
    }
  }
  return codes;
}

function reverseBits(value: number, count: number): number {
  let reversed = 0;
  for (let i = 0; i < count; i++) {
    reversed = (reversed << 1) | ((value >> i) & 1);
  }
  return reversed;
}
