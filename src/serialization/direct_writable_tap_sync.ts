import type { SyncWritableTapLike } from "./tap_sync.ts";
import { encoder } from "./text_encoding.ts";

const INITIAL_CAPACITY = 1024;

/** The most bytes a varint can take. */
const MAX_INT_BYTES = 5;
const MAX_LONG_BYTES = 10;

/**
 * Longs smaller than this (2^52) stay exact as numbers when doubled by the
 * zig-zag encoding. Number arithmetic is much faster than BigInt arithmetic.
 */
const EXACT_LONG_LIMIT = 2 ** 52;

/**
 * Longest string to copy one character at a time, which only works for ASCII.
 * Above this, starting up `TextEncoder` costs less than the loop.
 */
const MAX_COPIED_STRING_LENGTH = 48;

/**
 * How many array items to make room for at once. Not all of them, as an array
 * can have a length that is far more than the items it has.
 */
const ITEMS_PER_RESERVE = 1024;

/** Writes one array item that has another type than the array says. */
export type WriteItem = (tap: DirectSyncWritableTap, item: unknown) => void;

/** Longest byte array for which a loop beats `Uint8Array.set`. */
const MAX_COPIED_BYTES = 32;

/**
 * Encodes values into a byte array of its own, which grows as needed.
 *
 * It is the writing counterpart of `DirectSyncReadableTap`. Knowing where the
 * bytes go lets it write each one straight into place, where `SyncWritableTap`
 * builds every value in a scratch array and hands that to a buffer. As it
 * grows, the size of the output need not be worked out first.
 */
export class DirectSyncWritableTap implements SyncWritableTapLike {
  #bytes = new Uint8Array(INITIAL_CAPACITY);
  #view = new DataView(this.#bytes.buffer);
  #length = 0;

  /** The number of bytes written. */
  get length(): number {
    return this.#length;
  }

  /** The number of bytes that fit before the array has to grow. */
  get capacity(): number {
    return this.#bytes.length;
  }

  /**
   * Drops the bytes written after the first `length`, so that a value which
   * failed partway can be taken back.
   */
  truncate(length: number): void {
    if (length < 0 || length > this.#length) {
      throw new RangeError(
        `Cannot truncate ${this.#length} bytes to ${length}`,
      );
    }
    this.#length = length;
  }

  /**
   * Drops all bytes written. Also gives up an array that has grown beyond
   * `maxCapacity`, so that one big value does not hold on to its memory.
   */
  clear(maxCapacity: number): void {
    this.#length = 0;
    if (this.#bytes.length > Math.max(maxCapacity, INITIAL_CAPACITY)) {
      this.#bytes = new Uint8Array(INITIAL_CAPACITY);
      this.#view = new DataView(this.#bytes.buffer);
    }
  }

  /** Returns a copy of the bytes written. */
  toUint8Array(): Uint8Array<ArrayBuffer> {
    return this.#bytes.slice(0, this.#length);
  }

  /** Copies the bytes written into `target`, which must have room for them. */
  copyTo(target: Uint8Array, offset: number): void {
    copyBytes(this.#bytes, this.#length, target, offset);
  }

  /** Always true: the array grows, so writes cannot run out of space. */
  isValid(): boolean {
    return true;
  }

  /** Writes a boolean value as a single byte. */
  writeBoolean(value: boolean): void {
    const pos = this.#reserve(1);
    this.#bytes[pos] = value ? 1 : 0;
    this.#length = pos + 1;
  }

  /** Writes a zig-zag encoded 32-bit signed integer. */
  writeInt(value: number): void {
    // Only an int32 survives `| 0` unchanged.
    if ((value | 0) !== value) {
      throw new RangeError(
        `Value ${value} out of range for Avro int (-2147483648..2147483647)`,
      );
    }
    const pos = this.#reserve(MAX_INT_BYTES);
    this.#writeVarint32(pos, ((value << 1) ^ (value >> 31)) >>> 0);
  }

  /** Writes a zig-zag encoded 64-bit signed integer. */
  writeLong(value: bigint): void {
    if (typeof value !== "bigint") {
      throw new TypeError(`Avro long must be a bigint, got ${typeof value}`);
    }
    const number = Number(value);
    if (number <= -EXACT_LONG_LIMIT || number >= EXACT_LONG_LIMIT) {
      this.#writeBigLong(this.#reserve(MAX_LONG_BYTES), value);
      return;
    }
    this.#writeExactLong(number);
  }

  /** Writes a long that is given as a number, which must be a safe integer. */
  writeSafeLong(value: number): void {
    if (!Number.isSafeInteger(value)) {
      throw new RangeError(`Value ${value} is not a safe integer`);
    }
    if (value > -EXACT_LONG_LIMIT && value < EXACT_LONG_LIMIT) {
      this.#writeExactLong(value);
    } else {
      this.#writeBigLong(this.#reserve(MAX_LONG_BYTES), BigInt(value));
    }
  }

  /** Writes an integer within the exact range as a long. */
  #writeExactLong(number: number): void {
    let pos = this.#reserve(MAX_LONG_BYTES);
    let rest = number < 0 ? -2 * number - 1 : 2 * number;
    // Bitwise operators only work on 32 bits, so divide until the rest fits.
    while (rest > 0xffffffff) {
      this.#bytes[pos++] = (rest % 128) | 0x80;
      rest = Math.floor(rest / 128);
    }
    this.#writeVarint32(pos, rest);
  }

  /** Writes a 32-bit little-endian floating point number. */
  writeFloat(value: number): void {
    const pos = this.#reserve(4);
    this.#view.setFloat32(pos, value, true);
    this.#length = pos + 4;
  }

  /** Writes a 64-bit little-endian floating point number. */
  writeDouble(value: number): void {
    const pos = this.#reserve(8);
    this.#view.setFloat64(pos, value, true);
    this.#length = pos + 8;
  }

  /** Writes a fixed-length byte sequence. */
  writeFixed(buf: Uint8Array): void {
    if (!(buf instanceof Uint8Array)) {
      throw new TypeError(`Avro bytes must be a Uint8Array, got ${typeof buf}`);
    }
    const size = buf.length;
    const pos = this.#reserve(size);
    copyBytes(buf, size, this.#bytes, pos);
    this.#length = pos + size;
  }

  /** Writes a length-prefixed byte sequence. */
  writeBytes(buf: Uint8Array): void {
    this.writeLength(buf.length);
    this.writeFixed(buf);
  }

  /** Writes a length-prefixed UTF-8 string. */
  writeString(str: string): void {
    if (typeof str !== "string") {
      throw new TypeError(`Avro string must be a string, got ${typeof str}`);
    }
    if (str.length <= MAX_COPIED_STRING_LENGTH && this.#writeAscii(str)) {
      return;
    }
    // Encoded in place, after a gap for the prefix. The prefix holds the encoded
    // length, which is only known afterwards, so the gap is sized by a guess.
    const start = this.#reserve(MAX_LONG_BYTES + 3 * str.length);
    const guessedStart = start + lengthPrefixSize(str.length);
    const { written } = encoder.encodeInto(
      str,
      this.#bytes.subarray(guessedStart),
    );
    const textStart = start + lengthPrefixSize(written);
    if (textStart !== guessedStart) {
      this.#bytes.copyWithin(textStart, guessedStart, guessedStart + written);
    }
    this.writeLength(written);
    this.#length += written;
  }

  /** Writes raw binary bytes without a length prefix. */
  writeBinary(str: string, len: number): void {
    if (len <= 0) {
      return;
    }
    const pos = this.#reserve(len);
    for (let i = 0; i < len; i++) {
      this.#bytes[pos + i] = str.charCodeAt(i);
    }
    this.#length = pos + len;
  }

  // The methods below write the items of an array in one loop, which avoids a
  // call for each. They give an item of another type to `writeOther`, and not
  // its index, as an item with a getter can be something else the next time.
  // The caller gives the count that it wrote in front of them, for the same
  // reason: the length can change too.
  //
  // What they accept and write has to stay the same as in `writeSyncChecked` of
  // the item type and in the method above for one value. Calling that from the
  // loop would undo the gain. `array_type_bulk_write.test.ts` compares them.

  /** Writes all items. Those that are not an int go to `writeOther`. */
  writeIntItems(
    items: readonly unknown[],
    count: number,
    writeOther: WriteItem,
  ): void {
    for (let i = 0; i < count;) {
      const end = Math.min(count, i + ITEMS_PER_RESERVE);
      let pos = this.#reserve((end - i) * MAX_INT_BYTES);
      let bytes = this.#bytes;
      for (; i < end; i++) {
        const value = items[i];
        if (typeof value !== "number" || (value | 0) !== value) {
          this.#length = pos;
          writeOther(this, value);
          pos = this.#reserve((end - i - 1) * MAX_INT_BYTES);
          bytes = this.#bytes;
          continue;
        }
        let rest = ((value << 1) ^ (value >> 31)) >>> 0;
        while (rest > 0x7f) {
          bytes[pos++] = (rest & 0x7f) | 0x80;
          rest >>>= 7;
        }
        bytes[pos++] = rest;
      }
      this.#length = pos;
    }
  }

  /** Writes all items. Those that are not a number go to `writeOther`. */
  writeFloatItems(
    items: readonly unknown[],
    count: number,
    writeOther: WriteItem,
  ): void {
    for (let i = 0; i < count;) {
      const end = Math.min(count, i + ITEMS_PER_RESERVE);
      let pos = this.#reserve((end - i) * 4);
      let view = this.#view;
      for (; i < end; i++) {
        const value = items[i];
        if (typeof value !== "number") {
          this.#length = pos;
          writeOther(this, value);
          pos = this.#reserve((end - i - 1) * 4);
          view = this.#view;
          continue;
        }
        view.setFloat32(pos, value, true);
        pos += 4;
      }
      this.#length = pos;
    }
  }

  /** Writes all items. Those that are not a number go to `writeOther`. */
  writeDoubleItems(
    items: readonly unknown[],
    count: number,
    writeOther: WriteItem,
  ): void {
    for (let i = 0; i < count;) {
      const end = Math.min(count, i + ITEMS_PER_RESERVE);
      let pos = this.#reserve((end - i) * 8);
      let view = this.#view;
      for (; i < end; i++) {
        const value = items[i];
        if (typeof value !== "number") {
          this.#length = pos;
          writeOther(this, value);
          pos = this.#reserve((end - i - 1) * 8);
          view = this.#view;
          continue;
        }
        view.setFloat64(pos, value, true);
        pos += 8;
      }
      this.#length = pos;
    }
  }

  /** Writes all items. Those that are not a boolean go to `writeOther`. */
  writeBooleanItems(
    items: readonly unknown[],
    count: number,
    writeOther: WriteItem,
  ): void {
    for (let i = 0; i < count;) {
      const end = Math.min(count, i + ITEMS_PER_RESERVE);
      let pos = this.#reserve(end - i);
      let bytes = this.#bytes;
      for (; i < end; i++) {
        const value = items[i];
        if (typeof value !== "boolean") {
          this.#length = pos;
          writeOther(this, value);
          pos = this.#reserve(end - i - 1);
          bytes = this.#bytes;
          continue;
        }
        bytes[pos++] = value ? 1 : 0;
      }
      this.#length = pos;
    }
  }

  /** Makes room for `size` more bytes and returns where they go. */
  #reserve(size: number): number {
    const pos = this.#length;
    if (pos + size > this.#bytes.length) {
      this.#grow(pos + size);
    }
    return pos;
  }

  #grow(minCapacity: number): void {
    const bytes = new Uint8Array(
      Math.max(minCapacity, 2 * this.#bytes.length),
    );
    bytes.set(this.#bytes.subarray(0, this.#length));
    this.#bytes = bytes;
    this.#view = new DataView(bytes.buffer);
  }

  /** Writes a length or item count, which can be more than an int holds. */
  writeLength(length: number): void {
    if (length <= 0x7fffffff) {
      this.writeInt(length);
    } else {
      this.writeLong(BigInt(length));
    }
  }

  /** Writes an unsigned 32-bit varint at `pos`, in space already reserved. */
  #writeVarint32(pos: number, value: number): void {
    const bytes = this.#bytes;
    while (value > 0x7f) {
      bytes[pos++] = (value & 0x7f) | 0x80;
      value >>>= 7;
    }
    bytes[pos++] = value;
    this.#length = pos;
  }

  /** Writes a long that is too large for exact number arithmetic. */
  #writeBigLong(pos: number, value: bigint): void {
    if (BigInt.asIntN(64, value) !== value) {
      throw new RangeError(
        `Value ${value} out of range for Avro long (-9223372036854775808..9223372036854775807)`,
      );
    }
    let rest = BigInt.asUintN(64, (value << 1n) ^ (value >> 63n));
    while (rest > 0x7fn) {
      this.#bytes[pos++] = Number(rest & 0x7fn) | 0x80;
      rest >>= 7n;
    }
    this.#bytes[pos++] = Number(rest);
    this.#length = pos;
  }

  /** Writes a short string, or returns false when it is not all ASCII. */
  #writeAscii(str: string): boolean {
    const size = str.length;
    // The prefix is one byte, as the string is shorter than 64 characters.
    const pos = this.#reserve(1 + size);
    const bytes = this.#bytes;
    bytes[pos] = size << 1;
    for (let i = 0; i < size; i++) {
      const code = str.charCodeAt(i);
      if (code > 0x7f) {
        return false;
      }
      bytes[pos + 1 + i] = code;
    }
    this.#length = pos + 1 + size;
    return true;
  }
}

/** Copies the first `size` bytes of `source` to `offset` in `target`. */
function copyBytes(
  source: Uint8Array,
  size: number,
  target: Uint8Array,
  offset: number,
): void {
  if (size <= MAX_COPIED_BYTES) {
    for (let i = 0; i < size; i++) {
      target[offset + i] = source[i]!;
    }
  } else {
    target.set(
      source.length === size ? source : source.subarray(0, size),
      offset,
    );
  }
}

/** The number of bytes a zig-zag varint takes for a length. */
function lengthPrefixSize(length: number): number {
  let size = 1;
  for (let limit = 64; length >= limit; limit *= 128) {
    size++;
  }
  return size;
}
