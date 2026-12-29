/**
 * A synchronous decompressor for the "deflate" format of RFC 1951.
 *
 * The synchronous reader uses it. The asynchronous one uses the web standard
 * `DecompressionStream`, which has no synchronous form, and tries this only if
 * that fails.
 *
 * @module
 */

import {
  assignCodes,
  countLengths,
  DISTANCE_BASES,
  DISTANCE_EXTRA_BITS,
  DYNAMIC_BLOCK,
  END_OF_BLOCK,
  FIRST_LENGTH_SYMBOL,
  FIXED_BLOCK,
  FIXED_DISTANCE_LENGTHS,
  FIXED_LITERAL_LENGTHS,
  LENGTH_BASES,
  LENGTH_EXTRA_BITS,
  MAX_CODE_BITS,
  STORED_BLOCK,
} from "./deflate_format.ts";

/** The order in which the lengths of the code length code are stored. */
// deno-fmt-ignore
const CODE_LENGTH_ORDER: readonly number[] = [
  16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

// The symbols of the code length code that repeat a length. Those below them
// are the length itself.
const REPEAT_PREVIOUS = 16;
const REPEAT_ZERO = 17;

/**
 * Decompresses `input` up to the end of its final block. Bytes after that are
 * not looked at.
 *
 * @throws Error when the data is invalid, or ends before its final block does.
 */
export function inflate(input: Uint8Array): Uint8Array {
  return new Inflater(input).run();
}

/**
 * The most bits that index the table of a Huffman code. Longer codes are rare,
 * and a table for them would take longer to fill than a small block to read.
 */
const MAX_TABLE_BITS = 9;

/** A Huffman code. */
interface DecodingTable {
  /** The length of the longest code. */
  bits: number;
  /**
   * What the next bits of the input stand for: `symbol << 4 | length of its
   * code`, or zero where no code matches or the code is longer than the table.
   */
  entries: Uint16Array;
  /** How many codes there are of each length. */
  counts: Uint16Array;
  /** The symbols in the order of their codes, from short to long. */
  symbols: Uint16Array;
}

function invalid(reason: string): never {
  throw new Error(`Invalid deflate data: ${reason}`);
}

function buildTable(lengths: Uint8Array): DecodingTable {
  const counts = countLengths(lengths);
  // How much of all values of 15 bits start with a code. One of n bits takes
  // 1 / 2^n of them.
  const full = 1 << MAX_CODE_BITS;
  let filled = 0;
  let bits = 0;
  // Where the symbols of each length start in the order of the codes.
  const starts = new Uint16Array(MAX_CODE_BITS + 1);
  let symbolCount = 0;
  for (let length = 1; length <= MAX_CODE_BITS; length++) {
    const count = counts[length]!;
    starts[length] = symbolCount;
    symbolCount += count;
    if (count > 0) {
      filled += count * (full >> length);
      bits = length;
    }
  }
  if (filled > full) {
    invalid("too many codes of one length");
  }
  // "If only one distance code is used, it is encoded using one bit, not zero
  // bits; in this case there is a single code length of one, with one unused
  // code." There may also be no distance codes at all.
  if (filled < full && bits > 1) {
    invalid("incomplete set of codes");
  }

  const codes = assignCodes(lengths);
  const entries = new Uint16Array(1 << Math.min(bits, MAX_TABLE_BITS));
  const symbols = new Uint16Array(symbolCount);
  for (let symbol = 0; symbol < lengths.length; symbol++) {
    const length = lengths[symbol]!;
    if (length === 0) {
      continue;
    }
    symbols[starts[length]!++] = symbol;
    if (length <= MAX_TABLE_BITS) {
      // Any bits may follow the code.
      for (let i = codes[symbol]!; i < entries.length; i += 1 << length) {
        entries[i] = (symbol << 4) | length;
      }
    }
  }
  return { bits, entries, counts, symbols };
}

// Made once, as there can be very many blocks of a few bits each.
const FIXED_LITERALS = buildTable(FIXED_LITERAL_LENGTHS);
const FIXED_DISTANCES = buildTable(FIXED_DISTANCE_LENGTHS);

class Inflater {
  #input: Uint8Array;
  #position = 0;
  /** Bits taken from the input but not used yet, the next one lowest. */
  #bits = 0;
  #bitCount = 0;
  #output: Uint8Array;
  #length = 0;

  constructor(input: Uint8Array) {
    this.#input = input;
    this.#output = new Uint8Array(Math.max(1024, input.length * 2));
  }

  run(): Uint8Array {
    let isFinal = false;
    while (!isFinal) {
      isFinal = this.#readBits(1) === 1;
      this.#readBlock(this.#readBits(2));
    }
    return this.#output.slice(0, this.#length);
  }

  #readBlock(type: number): void {
    if (type === STORED_BLOCK) {
      this.#readStoredBlock();
    } else if (type === FIXED_BLOCK) {
      this.#readCompressedBlock(FIXED_LITERALS, FIXED_DISTANCES);
    } else if (type === DYNAMIC_BLOCK) {
      this.#readDynamicBlock();
    } else {
      invalid("unknown block type");
    }
  }

  #readStoredBlock(): void {
    // The rest of the current byte is not used.
    this.#dropBits(this.#bitCount & 7);
    const length = this.#readBits(16);
    const complement = this.#readBits(16);
    if (length !== (complement ^ 0xffff)) {
      invalid("wrong length of a stored block");
    }
    // At most two whole bytes were left above, so none is left now, and the
    // data starts at the current position.
    const end = this.#position + length;
    if (end > this.#input.length) {
      invalid("it ends early");
    }
    this.#reserve(length);
    this.#output.set(this.#input.subarray(this.#position, end), this.#length);
    this.#position = end;
    this.#length += length;
  }

  #readDynamicBlock(): void {
    const literalCount = this.#readBits(5) + 257;
    const distanceCount = this.#readBits(5) + 1;
    const codeLengthCount = this.#readBits(4) + 4;
    if (
      literalCount > FIRST_LENGTH_SYMBOL + LENGTH_BASES.length ||
      distanceCount > DISTANCE_BASES.length
    ) {
      invalid("too many symbols");
    }

    const codeLengthLengths = new Uint8Array(CODE_LENGTH_ORDER.length);
    for (let i = 0; i < codeLengthCount; i++) {
      codeLengthLengths[CODE_LENGTH_ORDER[i]!] = this.#readBits(3);
    }
    const lengths = this.#readCodeLengths(
      buildTable(codeLengthLengths),
      literalCount + distanceCount,
    );
    if (lengths[END_OF_BLOCK] === 0) {
      invalid("no code for the end of the block");
    }
    this.#readCompressedBlock(
      buildTable(lengths.subarray(0, literalCount)),
      buildTable(lengths.subarray(literalCount)),
    );
  }

  /** Reads `count` code lengths, which are compressed themselves. */
  #readCodeLengths(table: DecodingTable, count: number): Uint8Array {
    const lengths = new Uint8Array(count);
    let i = 0;
    while (i < count) {
      const symbol = this.#readSymbol(table);
      if (symbol < REPEAT_PREVIOUS) {
        lengths[i++] = symbol;
        continue;
      }

      let value = 0;
      let repeat: number;
      if (symbol === REPEAT_PREVIOUS) {
        if (i === 0) {
          invalid("no code length to repeat");
        }
        value = lengths[i - 1]!;
        repeat = 3 + this.#readBits(2);
      } else if (symbol === REPEAT_ZERO) {
        repeat = 3 + this.#readBits(3);
      } else {
        repeat = 11 + this.#readBits(7);
      }
      if (i + repeat > count) {
        invalid("too many code lengths");
      }
      lengths.fill(value, i, i + repeat);
      i += repeat;
    }
    return lengths;
  }

  #readCompressedBlock(
    literals: DecodingTable,
    distances: DecodingTable,
  ): void {
    let symbol = this.#readSymbol(literals);
    while (symbol !== END_OF_BLOCK) {
      if (symbol < END_OF_BLOCK) {
        this.#reserve(1);
        this.#output[this.#length++] = symbol;
      } else {
        this.#copyMatch(symbol - FIRST_LENGTH_SYMBOL, distances);
      }
      symbol = this.#readSymbol(literals);
    }
  }

  /** Reads the rest of a match, and repeats the output that it refers to. */
  #copyMatch(lengthIndex: number, distances: DecodingTable): void {
    // The fixed codes have two lengths and two distances that mean nothing.
    if (lengthIndex >= LENGTH_BASES.length) {
      invalid("unknown length");
    }
    const length = LENGTH_BASES[lengthIndex]! +
      this.#readBits(LENGTH_EXTRA_BITS[lengthIndex]!);

    const distanceIndex = this.#readSymbol(distances);
    if (distanceIndex >= DISTANCE_BASES.length) {
      invalid("unknown distance");
    }
    const distance = DISTANCE_BASES[distanceIndex]! +
      this.#readBits(DISTANCE_EXTRA_BITS[distanceIndex]!);
    if (distance > this.#length) {
      invalid("a distance goes back to before the start");
    }

    this.#reserve(length);
    const output = this.#output;
    const end = this.#length + length;
    // One byte at a time, as a match may repeat bytes that it made itself.
    for (let i = this.#length; i < end; i++) {
      output[i] = output[i - distance]!;
    }
    this.#length = end;
  }

  #readSymbol(table: DecodingTable): number {
    this.#takeBits(table.bits);
    const entry = table.entries[this.#bits & (table.entries.length - 1)]!;
    if (entry === 0) {
      return this.#readLongSymbol(table);
    }
    this.#dropBits(entry & 15);
    return entry >> 4;
  }

  /**
   * Reads a symbol that the table does not have, one bit at a time. The codes of
   * one length are consecutive numbers, and those of the next length go on after
   * them with a zero added. So the first code and the count of each length tell
   * whether the bits so far are a code.
   */
  #readLongSymbol({ bits, counts, symbols }: DecodingTable): number {
    let code = 0;
    let first = 0;
    let start = 0;
    for (let length = 1; length <= bits; length++) {
      code = (code << 1) | ((this.#bits >> (length - 1)) & 1);
      const count = counts[length]!;
      if (code < first + count) {
        this.#dropBits(length);
        return symbols[start + code - first]!;
      }
      first = (first + count) << 1;
      start += count;
    }
    invalid("unknown code");
  }

  #readBits(count: number): number {
    this.#takeBits(count);
    const value = this.#bits & ((1 << count) - 1);
    this.#dropBits(count);
    return value;
  }

  /**
   * Takes bytes from the input until there are `count` bits, or fewer when the
   * input ends, as a code can be shorter than the longest one.
   */
  #takeBits(count: number): void {
    while (this.#bitCount < count && this.#position < this.#input.length) {
      this.#bits |= this.#input[this.#position++]! << this.#bitCount;
      this.#bitCount += 8;
    }
  }

  #dropBits(count: number): void {
    if (count > this.#bitCount) {
      invalid("it ends early");
    }
    this.#bits >>>= count;
    this.#bitCount -= count;
  }

  /** Makes room for `count` more bytes of output. */
  #reserve(count: number): void {
    const needed = this.#length + count;
    if (needed > this.#output.length) {
      const larger = new Uint8Array(Math.max(needed, this.#output.length * 2));
      larger.set(this.#output);
      this.#output = larger;
    }
  }
}
