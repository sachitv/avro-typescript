/**
 * A synchronous compressor for the "deflate" format of RFC 1951.
 *
 * Only the synchronous writer uses it. The asynchronous one uses the web
 * standard `CompressionStream`, which has no synchronous form.
 *
 * It replaces repeated data by references to where it was before, and writes
 * the result with the fixed Huffman codes of the format. zlib also makes codes
 * that suit the data, so its output is smaller.
 *
 * @module
 */

import {
  assignCodes,
  DISTANCE_BASES,
  DISTANCE_EXTRA_BITS,
  END_OF_BLOCK,
  FIRST_LENGTH_SYMBOL,
  FIXED_BLOCK,
  FIXED_DISTANCE_LENGTHS,
  FIXED_LITERAL_LENGTHS,
  LENGTH_BASES,
  LENGTH_EXTRA_BITS,
  STORED_BLOCK,
  WINDOW_SIZE,
} from "./deflate_format.ts";

/** The most input for one block, which is what a stored block can hold. */
const MAX_BLOCK_SIZE = 65535;
/** About what a stored block takes on top of its data: at most 42 bits. */
const STORED_BLOCK_OVERHEAD = 5;

const MIN_MATCH = 3;
const MAX_MATCH = 258;
/**
 * How many earlier places to try for one match. More find longer matches, but
 * without a limit, long runs would be compared with every place in the window.
 */
const MAX_TRIES = 32;

const HASH_BITS = 15;
const NOWHERE = -1;

const LITERAL_CODES = assignCodes(FIXED_LITERAL_LENGTHS);
const DISTANCE_CODES = assignCodes(FIXED_DISTANCE_LENGTHS);

/** Compresses `input`. */
export function deflate(input: Uint8Array): Uint8Array {
  const blockCount = Math.max(1, Math.ceil(input.length / MAX_BLOCK_SIZE));
  // A block is written with the fixed codes first, which take up to 9 bits for
  // a byte, and is stored instead if that makes it smaller.
  const output = new BitWriter(
    Math.ceil(input.length * 9 / 8) + blockCount * STORED_BLOCK_OVERHEAD,
  );
  const matches = new MatchFinder(input);

  for (let block = 0; block < blockCount; block++) {
    const start = block * MAX_BLOCK_SIZE;
    const end = Math.min(start + MAX_BLOCK_SIZE, input.length);
    const isFinal = block === blockCount - 1;

    const before = output.save();
    writeFixedBlock(output, input, matches, start, end, isFinal);
    if (output.length >= before.length + end - start + STORED_BLOCK_OVERHEAD) {
      output.restore(before);
      writeStoredBlock(output, input.subarray(start, end), isFinal);
    }
  }
  return output.finish();
}

function writeBlockHead(
  output: BitWriter,
  type: number,
  isFinal: boolean,
): void {
  output.writeBits(isFinal ? 1 : 0, 1);
  output.writeBits(type, 2);
}

function writeStoredBlock(
  output: BitWriter,
  data: Uint8Array,
  isFinal: boolean,
): void {
  writeBlockHead(output, STORED_BLOCK, isFinal);
  output.fillByte();
  output.writeBits(data.length, 16);
  output.writeBits(data.length ^ 0xffff, 16);
  output.writeBytes(data);
}

function writeFixedBlock(
  output: BitWriter,
  input: Uint8Array,
  matches: MatchFinder,
  start: number,
  end: number,
  isFinal: boolean,
): void {
  writeBlockHead(output, FIXED_BLOCK, isFinal);
  let position = start;
  while (position < end) {
    const { length, distance } = matches.find(position, end);
    if (length < MIN_MATCH) {
      writeLiteral(output, input[position]!);
      matches.add(position);
      position++;
    } else {
      writeMatch(output, length, distance);
      for (const next = position + length; position < next; position++) {
        matches.add(position);
      }
    }
  }
  writeLiteral(output, END_OF_BLOCK);
}

function writeLiteral(output: BitWriter, symbol: number): void {
  output.writeBits(LITERAL_CODES[symbol]!, FIXED_LITERAL_LENGTHS[symbol]!);
}

function writeMatch(output: BitWriter, length: number, distance: number): void {
  const lengthIndex = LENGTH_BASES.findLastIndex((base) => base <= length);
  writeLiteral(output, FIRST_LENGTH_SYMBOL + lengthIndex);
  output.writeBits(
    length - LENGTH_BASES[lengthIndex]!,
    LENGTH_EXTRA_BITS[lengthIndex]!,
  );

  const distanceIndex = DISTANCE_BASES.findLastIndex((base) =>
    base <= distance
  );
  output.writeBits(
    DISTANCE_CODES[distanceIndex]!,
    FIXED_DISTANCE_LENGTHS[distanceIndex]!,
  );
  output.writeBits(
    distance - DISTANCE_BASES[distanceIndex]!,
    DISTANCE_EXTRA_BITS[distanceIndex]!,
  );
}

/** Part of the input that also occurs `distance` bytes earlier. */
interface Match {
  length: number;
  distance: number;
}

/** Finds earlier places in the input that have the same bytes as a later one. */
class MatchFinder {
  #input: Uint8Array;
  /** The last place of each hash of three bytes. */
  #last = new Int32Array(1 << HASH_BITS).fill(NOWHERE);
  /** For the places in the window, the place before it with the same hash. */
  #previous = new Int32Array(WINDOW_SIZE);

  constructor(input: Uint8Array) {
    this.#input = input;
  }

  /**
   * Finds a long match for the bytes from `position` up to `end`. The length is
   * zero if there is none.
   */
  find(position: number, end: number): Match {
    const input = this.#input;
    const maxLength = Math.min(MAX_MATCH, end - position);
    let length = 0;
    let distance = 0;
    let candidate = this.#last[this.#hash(position)]!;
    for (
      let tries = 0;
      tries < MAX_TRIES && length < maxLength && candidate !== NOWHERE &&
      position - candidate <= WINDOW_SIZE;
      tries++
    ) {
      let same = 0;
      while (
        same < maxLength && input[candidate + same] === input[position + same]
      ) {
        same++;
      }
      if (same > length) {
        length = same;
        distance = position - candidate;
      }
      candidate = this.#previous[candidate % WINDOW_SIZE]!;
    }
    return { length, distance };
  }

  /** Makes `position` a place that later matches can refer to. */
  add(position: number): void {
    const hash = this.#hash(position);
    this.#previous[position % WINDOW_SIZE] = this.#last[hash]!;
    this.#last[hash] = position;
  }

  #hash(position: number): number {
    const input = this.#input;
    // Past the end of the input, `undefined` counts as zero here.
    const bytes = input[position]! | input[position + 1]! << 8 |
      input[position + 2]! << 16;
    // Multiplying spreads the bytes over the upper bits, which are then used.
    return Math.imul(bytes, 0x9e3779b1) >>> (32 - HASH_BITS);
  }
}

/** Where a {@link BitWriter} was, to go back to. */
interface SavedPosition {
  length: number;
  bits: number;
  bitCount: number;
}

/** Writes numbers of any number of bits, the lowest bit first. */
class BitWriter {
  #bytes: Uint8Array;
  #length = 0;
  /** Bits that do not fill a byte yet, the first one lowest. */
  #bits = 0;
  #bitCount = 0;

  /** @param capacity The most bytes that will be written. */
  constructor(capacity: number) {
    this.#bytes = new Uint8Array(capacity);
  }

  /** The number of whole bytes so far. */
  get length(): number {
    return this.#length;
  }

  writeBits(value: number, count: number): void {
    this.#bits |= value << this.#bitCount;
    this.#bitCount += count;
    while (this.#bitCount >= 8) {
      this.#bytes[this.#length++] = this.#bits;
      this.#bits >>>= 8;
      this.#bitCount -= 8;
    }
  }

  /** Writes zeros up to the end of the current byte. */
  fillByte(): void {
    this.writeBits(0, -this.#bitCount & 7);
  }

  /** Writes whole bytes. There must be no bits that do not fill a byte. */
  writeBytes(bytes: Uint8Array): void {
    this.#bytes.set(bytes, this.#length);
    this.#length += bytes.length;
  }

  save(): SavedPosition {
    return {
      length: this.#length,
      bits: this.#bits,
      bitCount: this.#bitCount,
    };
  }

  /** Drops everything written since `saved`. */
  restore(saved: SavedPosition): void {
    this.#length = saved.length;
    this.#bits = saved.bits;
    this.#bitCount = saved.bitCount;
  }

  finish(): Uint8Array {
    this.fillByte();
    return this.#bytes.slice(0, this.#length);
  }
}
