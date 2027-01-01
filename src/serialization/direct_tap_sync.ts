import { decodeUtf8Range } from "./text_encoding.ts";
import type { SyncReadableTapLike } from "./tap_sync.ts";
import { compareUint8Arrays } from "./compare_bytes.ts";
import { bigIntToSafeNumber } from "./conversion.ts";
import { ReadBufferError } from "./buffers/buffer_error.ts";

/**
 * Powers of 2^7 for number-space varint accumulation. Seven payload bytes
 * carry 49 bits, comfortably inside the 53-bit exact-integer range of a
 * double, so longs encoded in up to 7 bytes (magnitudes below 2^48) decode
 * with plain float arithmetic and a single BigInt conversion instead of a
 * BigInt operation per byte. Longer varints fall back to the BigInt loop.
 */
const VARINT_POW7 = [
  1,
  128,
  16384,
  2097152,
  268435456,
  34359738368,
  4398046511104,
];

/**
 * Most values to make in one record, by default, from array items that take no
 * bytes, such as nulls. All the data has is their count, so a few bytes could
 * otherwise claim enough of them to run out of memory, which ends the process.
 */
const MAX_EMPTY_VALUES = 10_000_000;

/**
 * Rejects a varint that needs more than the five bytes an int32 can occupy.
 *
 * Kept out of line so the inline decode loops stay small enough for V8 to
 * inline while still reporting exactly what {@link SyncReadableTap.readInt}
 * reports for the same bytes.
 */
function throwVarintTooLong(): never {
  throw new RangeError(
    "Varint requires more than 5 bytes (int32 range exceeded)",
  );
}

/** Rejects a 5th varint byte carrying bits beyond the int32 range. */
function throwVarintFifthByte(): never {
  throw new RangeError(
    "5th byte of varint has bits above 0x0F set (int32 range exceeded)",
  );
}

/**
 * Buffers shorter than this do not get a DataView for floats and doubles.
 * Making one takes longer than decoding the few values they can hold.
 */
const MIN_VIEWED_BYTES = 64;

/**
 * The power of two that scales the fraction of a double, by its exponent bits.
 * Only ever read. Looking one up is faster than working it out per value.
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
 * Decodes an IEEE 754 float as `DataView.getFloat32` does, without a view.
 * All steps are exact, as a double holds every float.
 */
function floatAt(buf: Uint8Array, pos: number): number {
  const bits = int32At(buf, pos);
  const exponent = bits >>> 23 & 0xff;
  const fraction = bits & 0x7fffff;
  let value: number;
  if (exponent === 0xff) {
    value = fraction === 0 ? Infinity : NaN;
  } else if (exponent === 0) {
    value = fraction * 2 ** -149;
  } else {
    value = (fraction + 2 ** 23) * FRACTION_SCALES[exponent + 925]!;
  }
  return bits < 0 ? -value : value;
}

/**
 * Decodes an IEEE 754 double as `DataView.getFloat64` does, without a view.
 * All steps are exact: the fraction is an integer below 2^53, and it is scaled
 * by a power of two to a value that is itself a double.
 */
function doubleAt(buf: Uint8Array, pos: number): number {
  const high = int32At(buf, pos + 4);
  const exponent = high >>> 20 & 0x7ff;
  const fraction = (high & 0xfffff) * 2 ** 32 + (int32At(buf, pos) >>> 0);
  let value: number;
  if (exponent === 0x7ff) {
    value = fraction === 0 ? Infinity : NaN;
  } else if (exponent === 0) {
    value = fraction * FRACTION_SCALES[0]!;
  } else {
    value = (fraction + 2 ** 52) * FRACTION_SCALES[exponent]!;
  }
  return high < 0 ? -value : value;
}

/** Reports a read outside the buffer as {@link SyncReadableTap} does. */
function throwOutOfBounds(offset: number, size: number, length: number): never {
  throw new ReadBufferError(
    size < 0 || offset < 0
      ? `Offset and size must be non-negative. Got offset=${offset}, size=${size}`
      : `Operation exceeds buffer bounds. offset=${offset}, size=${size}, bufferLength=${length}`,
    offset,
    size,
    length,
  );
}

/**
 * High-performance synchronous readable tap that works directly on a Uint8Array.
 *
 * This tap eliminates the buffer abstraction overhead present in SyncReadableTap:
 * - No virtual dispatch through ISyncReadable interface
 * - No subarray() allocation for each byte or number read
 * - Direct array access with a single position cursor
 *
 * Reads and skips that run past the end of the buffer throw ReadBufferError, so
 * corrupt data cannot decode to made-up values. Varints are checked once, after
 * their last byte: a missing byte reads as `undefined`, which ends the varint.
 *
 * `bytes` and `fixed` values are views of the buffer, so it must not change
 * while they are in use.
 */
export class DirectSyncReadableTap implements SyncReadableTapLike {
  readonly #buf: Uint8Array;
  #pos: number;
  #maxItems: number | undefined;
  #itemsLeft = 0;
  #maxEmptyValues = MAX_EMPTY_VALUES;
  #emptyValuesLeft = MAX_EMPTY_VALUES;
  // Created lazily: only float/double reads need it, and constructing a
  // DataView is a measurable cost when a tap is created per decode call.
  #dataView: DataView | null = null;

  /**
   * Creates a direct sync tap over an existing byte buffer.
   * @param buf The buffer to read from.
   * @param pos The initial read position.
   */
  constructor(buf: Uint8Array, pos = 0) {
    this.#buf = buf;
    this.#pos = pos;
  }

  /**
   * Starts a new per-record item count.
   * @param max The most array items and map entries to read in one record. The
   * values in items that take no bytes always have a limit of their own, which
   * a higher `max` raises.
   */
  limitItems(max?: number): void {
    this.#maxItems = max;
    this.#itemsLeft = max ?? 0;
    this.#maxEmptyValues = Math.max(max ?? 0, MAX_EMPTY_VALUES);
    this.#emptyValuesLeft = this.#maxEmptyValues;
  }

  /**
   * Claims one array or map block's items against the record's limit.
   * @param count The block's item count.
   * @param emptyValues How many values each item makes out of no bytes.
   * @throws RangeError when one of the record's limits is exceeded.
   */
  claimItems(count: number, emptyValues = 0): void {
    if (this.#maxItems !== undefined) {
      if (count > this.#itemsLeft) {
        throw new RangeError(
          `Record has more than maxItemsPerRecord (${this.#maxItems}) array items and map entries`,
        );
      }
      this.#itemsLeft -= count;
    }
    const values = count * emptyValues;
    if (values > this.#emptyValuesLeft) {
      throw new RangeError(
        `Record has more than ${this.#maxEmptyValues} values in array items that take no bytes. When reading a file, a maxItemsPerRecord above that allows more.`,
      );
    }
    this.#emptyValuesLeft -= values;
  }

  /** Advances past `size` bytes, which must exist, returning their offset. */
  #take(size: number): number {
    const pos = this.#pos;
    const end = pos + size;
    if (size < 0 || pos < 0 || end > this.#buf.length) {
      throwOutOfBounds(pos, size, this.#buf.length);
    }
    this.#pos = end;
    return pos;
  }

  /** Moves to `pos`, the end of a varint, unless that is past the buffer. */
  #endVarint(pos: number): void {
    if (this.#pos < 0) {
      throwOutOfBounds(this.#pos, 1, this.#buf.length);
    }
    if (pos > this.#buf.length) {
      throwOutOfBounds(pos - 1, 1, this.#buf.length);
    }
    this.#pos = pos;
  }

  /**
   * Checks that `count` values of at least one byte each can follow, so a
   * corrupt count fails before the loop that would read them.
   */
  #checkCount(count: number): void {
    if (this.#pos < 0 || count > this.#buf.length - this.#pos) {
      throwOutOfBounds(this.#pos, count, this.#buf.length);
    }
  }

  #getDataView(): DataView {
    return this.#dataView ??= new DataView(
      this.#buf.buffer,
      this.#buf.byteOffset,
      this.#buf.byteLength,
    );
  }

  /** Returns the current position in the buffer. */
  get pos(): number {
    return this.#pos;
  }

  /** Sets the current position in the buffer. */
  set pos(value: number) {
    this.#pos = value;
  }

  /** Returns whether the cursor is positioned within the buffer bounds. */
  isValid(): boolean {
    return this.#pos >= 0 && this.#pos <= this.#buf.length;
  }

  /** Returns whether more data can be read from the current position. */
  canReadMore(): boolean {
    return this.#pos < this.#buf.length;
  }

  /** Returns the buffer contents from the start up to the current cursor. */
  getValue(): Uint8Array {
    return this.#buf.subarray(0, this.#pos);
  }

  /** Reads the next byte as a boolean value and advances the cursor. */
  readBoolean(): boolean {
    return !!this.#buf[this.#take(1)];
  }

  /** Skips a boolean value by advancing the cursor by one byte. */
  skipBoolean(): void {
    this.#take(1);
  }

  /**
   * Reads a variable-length zig-zag encoded 32-bit signed integer.
   * Optimized: direct array access with one bounds check per varint.
   *
   * Range validation matches {@link SyncReadableTap.readInt} byte for byte:
   * without the six-byte rejection a `1 << 35` shift silently wraps to
   * `1 << 3` and a malformed varint decodes to a plausible wrong value.
   */
  readInt(): number {
    const buf = this.#buf;
    let pos = this.#pos;
    let result = 0;
    let shift = 0;
    let byte: number;

    do {
      byte = buf[pos++]!;
      // Nested so well-formed varints pay a single branch per byte.
      if (shift >= 28) {
        if (shift >= 35) {
          throwVarintTooLong();
        }
        // 5th byte: only the low 4 bits encode valid int32 data.
        if ((byte & 0x70) !== 0) {
          throwVarintFifthByte();
        }
      }
      result |= (byte & 0x7f) << shift;
      shift += 7;
    } while ((byte & 0x80) !== 0);

    this.#endVarint(pos);
    return (result >>> 1) ^ -(result & 1);
  }

  /**
   * Reads a variable-length zig-zag encoded 64-bit signed integer as bigint.
   *
   * Optimized: varints of up to 7 payload bytes (magnitudes below 2^48 —
   * every timestamp and most ids) accumulate in exact double arithmetic and
   * convert to bigint once; only longer varints take the per-byte BigInt loop.
   */
  readLong(): bigint {
    const buf = this.#buf;
    let pos = this.#pos;
    let value = 0;
    let i = 0;
    let byte: number;

    do {
      byte = buf[pos++]!;
      if (i === 7) {
        // 8+ payload bytes exceed the exact double range; redo in bigint
        // from the unchanged cursor position.
        return this.#readLongBig();
      }
      value += (byte & 0x7f) * VARINT_POW7[i]!;
      i++;
    } while ((byte & 0x80) !== 0);

    this.#endVarint(pos);
    const half = value / 2;
    return value % 2 === 0 ? BigInt(half) : BigInt(-(half + 0.5));
  }

  /** BigInt fallback for varints longer than 7 payload bytes. */
  #readLongBig(): bigint {
    const buf = this.#buf;
    let pos = this.#pos;
    let shift = 0n;
    let result = 0n;
    let byte: number;

    do {
      byte = buf[pos++]!;
      if (shift >= 64n) {
        throw new RangeError(
          "Varint requires more than 10 bytes (int64 range exceeded)",
        );
      }
      const chunk = BigInt.asUintN(64, BigInt(byte & 0x7f) << shift);
      result = BigInt.asUintN(64, result | chunk);
      shift += 7n;
    } while ((byte & 0x80) !== 0);

    this.#endVarint(pos);

    const shifted = BigInt.asUintN(64, result >> 1n);
    const sign = BigInt.asUintN(64, -(result & 1n));
    return BigInt.asIntN(64, shifted ^ sign);
  }

  /** Skips a zig-zag encoded 32-bit integer. */
  skipInt(): void {
    this.skipLong();
  }

  /** Skips a zig-zag encoded 64-bit integer by advancing past continuation bytes. */
  skipLong(): void {
    const buf = this.#buf;
    let pos = this.#pos;
    while (buf[pos++]! & 0x80) {
      /* continue until we find a byte without continuation bit */
    }
    this.#endVarint(pos);
  }

  /** Reads a 32-bit little-endian floating point number. */
  readFloat(): number {
    return this.#buf.length < MIN_VIEWED_BYTES
      ? floatAt(this.#buf, this.#take(4))
      : this.#getDataView().getFloat32(this.#take(4), true);
  }

  /** Skips a 32-bit floating point value by advancing four bytes. */
  skipFloat(): void {
    this.#take(4);
  }

  /** Reads a 64-bit little-endian floating point number. */
  readDouble(): number {
    return this.#buf.length < MIN_VIEWED_BYTES
      ? doubleAt(this.#buf, this.#take(8))
      : this.#getDataView().getFloat64(this.#take(8), true);
  }

  /** Skips a 64-bit floating point value by advancing eight bytes. */
  skipDouble(): void {
    this.#take(8);
  }

  /** Reads a fixed-length byte sequence, returning a view of the buffer. */
  readFixed(len: number): Readonly<Uint8Array> {
    const pos = this.#take(len);
    return this.#buf.subarray(pos, pos + len);
  }

  /** Skips a fixed-length byte sequence. */
  skipFixed(len: number): void {
    this.#take(len);
  }

  /**
   * Reads a length prefix as a number. Avro encodes lengths as longs; the
   * 32-bit fast path covers varints up to 4 payload bytes (lengths below
   * 2^27), and wider varints fall back to a full long read from the
   * unchanged cursor position so valid long lengths decode the same as in
   * the async path.
   */
  readLength(context: string): number {
    const buf = this.#buf;
    let pos = this.#pos;
    let result = 0;
    let shift = 0;
    let byte: number;
    do {
      byte = buf[pos++]!;
      if (shift >= 28) {
        return bigIntToSafeNumber(this.readLong(), context);
      }
      result |= (byte & 0x7f) << shift;
      shift += 7;
    } while ((byte & 0x80) !== 0);
    this.#endVarint(pos);
    return (result >>> 1) ^ -(result & 1);
  }

  /** Reads a length-prefixed byte sequence, returning a view of the buffer. */
  readBytes(): Readonly<Uint8Array> {
    const length = this.readLength("readBytes length");
    if (length < 0) {
      throw new RangeError(`Invalid negative bytes length: ${length}`);
    }
    return this.readFixed(length);
  }

  /** Skips a length-prefixed byte sequence. */
  skipBytes(): void {
    const len = this.readLength("skipBytes length");
    if (len < 0) {
      throw new RangeError(`Invalid negative bytes length: ${len}`);
    }
    this.#take(len);
  }

  /**
   * Reads a length-prefixed UTF-8 string.
   *
   * Performance: Uses decodeUtf8Range, which applies String.fromCharCode for
   * short ASCII strings and TextDecoder for larger strings, decoding directly
   * from the backing buffer without a subarray allocation.
   * See packages/benchmarks/text_encoding_bench.ts for benchmark data.
   */
  readString(): string {
    const len = this.readLength("readString length");
    if (len < 0) {
      throw new RangeError(`Invalid negative string length: ${len}`);
    }
    if (len === 0) {
      return "";
    }
    const pos = this.#take(len);
    return decodeUtf8Range(this.#buf, pos, pos + len);
  }

  /** Skips a length-prefixed UTF-8 string. */
  skipString(): void {
    const len = this.readLength("skipString length");
    if (len < 0) {
      throw new RangeError(`Invalid negative string length: ${len}`);
    }
    this.#take(len);
  }

  /** Compares boolean values from this tap and another. */
  matchBoolean(tap: SyncReadableTapLike): number {
    const v1 = this.readBoolean();
    const v2 = tap.readBoolean();
    return Number(v1) - Number(v2);
  }

  /** Compares 32-bit integer values from this tap and another. */
  matchInt(tap: SyncReadableTapLike): number {
    return this.matchLong(tap);
  }

  /** Compares 64-bit integer values from this tap and another. */
  matchLong(tap: SyncReadableTapLike): number {
    const n1 = this.readLong();
    const n2 = tap.readLong();
    if (n1 === n2) {
      return 0;
    } else if (n1 < n2) {
      return -1;
    } else {
      return 1;
    }
  }

  /** Compares 32-bit float values from this tap and another. */
  matchFloat(tap: SyncReadableTapLike): number {
    const n1 = this.readFloat();
    const n2 = tap.readFloat();
    if (n1 === n2) {
      return 0;
    } else if (n1 < n2) {
      return -1;
    } else {
      return 1;
    }
  }

  /** Compares 64-bit double values from this tap and another. */
  matchDouble(tap: SyncReadableTapLike): number {
    const n1 = this.readDouble();
    const n2 = tap.readDouble();
    if (n1 === n2) {
      return 0;
    } else if (n1 < n2) {
      return -1;
    } else {
      return 1;
    }
  }

  /** Compares fixed-length byte sequences from this tap and another. */
  matchFixed(tap: SyncReadableTapLike, len: number): number {
    const f1 = this.readFixed(len);
    const f2 = tap.readFixed(len);
    return compareUint8Arrays(f1, f2);
  }

  /** Compares length-prefixed byte sequences from this tap and another. */
  matchBytes(tap: SyncReadableTapLike): number {
    return this.matchString(tap);
  }

  /**
   * Compares length-prefixed strings from this tap and another.
   *
   * Lengths decode through the long-capable path so a length above the int32
   * fast-path range compares the same here as {@link SyncReadableTap} and as
   * this tap's own {@link readString}.
   */
  matchString(tap: SyncReadableTapLike): number {
    const l1 = this.readLength("matchString length this");
    const b1 = this.readFixed(l1);
    const l2 = tap.readLength("matchString length other");
    const b2 = tap.readFixed(l2);
    return compareUint8Arrays(b1, b2);
  }

  // ==========================================================================
  // BULK READ METHODS (for array optimization)
  // ==========================================================================
  // These methods read multiple values in a tight loop, avoiding the virtual
  // dispatch overhead of calling itemsType.readSync(tap) for each element.

  /**
   * Reads an array of varint-encoded zig-zag 32-bit integers directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of integers to read.
   */
  readIntArrayInto(result: number[], startIdx: number, count: number): void {
    this.#checkCount(count);
    const buf = this.#buf;
    let pos = this.#pos;

    for (let i = 0; i < count; i++) {
      // Inline varint decode + zig-zag
      let value = 0;
      let shift = 0;
      let byte: number;
      do {
        byte = buf[pos++]!;
        if (shift >= 28) {
          if (shift >= 35) {
            throwVarintTooLong();
          }
          if ((byte & 0x70) !== 0) {
            throwVarintFifthByte();
          }
        }
        value |= (byte & 0x7f) << shift;
        shift += 7;
      } while ((byte & 0x80) !== 0);
      result[startIdx + i] = (value >>> 1) ^ -(value & 1);
    }

    this.#endVarint(pos);
  }

  /**
   * Reads an array of varint-encoded zig-zag 64-bit integers (bigint) directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of longs to read.
   */
  readLongArrayInto(result: bigint[], startIdx: number, count: number): void {
    this.#checkCount(count);
    const buf = this.#buf;
    let pos = this.#pos;

    for (let i = 0; i < count; i++) {
      // Number-space accumulation, exact for varints up to 7 payload bytes;
      // longer varints re-decode this element through the BigInt fallback.
      const elementStart = pos;
      let value = 0;
      let byteIndex = 0;
      let byte: number;
      let overflowed = false;
      do {
        byte = buf[pos++]!;
        if (byteIndex === 7) {
          overflowed = true;
          break;
        }
        value += (byte & 0x7f) * VARINT_POW7[byteIndex]!;
        byteIndex++;
      } while ((byte & 0x80) !== 0);

      if (overflowed) {
        this.#pos = elementStart;
        result[startIdx + i] = this.#readLongBig();
        pos = this.#pos;
        continue;
      }

      const half = value / 2;
      result[startIdx + i] = value % 2 === 0
        ? BigInt(half)
        : BigInt(-(half + 0.5));
    }

    this.#endVarint(pos);
  }

  /**
   * Reads 32-bit floats directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of floats to read.
   */
  readFloatArrayInto(result: number[], startIdx: number, count: number): void {
    const dv = this.#getDataView();
    let pos = this.#take(4 * count);

    for (let i = 0; i < count; i++) {
      result[startIdx + i] = dv.getFloat32(pos, true);
      pos += 4;
    }
  }

  /**
   * Reads 64-bit doubles directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of doubles to read.
   */
  readDoubleArrayInto(result: number[], startIdx: number, count: number): void {
    const dv = this.#getDataView();
    let pos = this.#take(8 * count);

    for (let i = 0; i < count; i++) {
      result[startIdx + i] = dv.getFloat64(pos, true);
      pos += 8;
    }
  }

  /**
   * Reads an array of booleans directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of booleans to read.
   */
  readBooleanArrayInto(
    result: boolean[],
    startIdx: number,
    count: number,
  ): void {
    const buf = this.#buf;
    let pos = this.#take(count);

    for (let i = 0; i < count; i++) {
      result[startIdx + i] = !!buf[pos++];
    }
  }

  /**
   * Reads an array of strings directly into an array.
   * @param result Pre-allocated array to fill starting at startIdx.
   * @param startIdx Index in result to start writing.
   * @param count Number of strings to read.
   */
  readStringArrayInto(result: string[], startIdx: number, count: number): void {
    this.#checkCount(count);
    for (let i = 0; i < count; i++) {
      result[startIdx + i] = this.readString();
    }
  }
}
