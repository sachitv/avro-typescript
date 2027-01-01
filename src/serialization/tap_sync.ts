import { bigIntToSafeNumber } from "./conversion.ts";
import { compareUint8Arrays } from "./compare_bytes.ts";
import { decodeWithFastPath, encoder } from "./text_encoding.ts";
import { TapBase } from "./tap.ts";
import {
  claimEmptyValues,
  MAX_EMPTY_VALUES,
} from "./internal/empty_value_limit.ts";
import type { ISyncReadable, ISyncWritable } from "./buffers/buffer_sync.ts";
import { ReadBufferError } from "./buffers/buffer_error.ts";
import {
  SyncInMemoryReadableBuffer,
  SyncInMemoryWritableBuffer,
} from "./buffers/in_memory_buffer_sync.ts";

/**
 * Type guard to check if an object implements ISyncReadable.
 */
function isISyncReadable(obj: unknown): obj is ISyncReadable {
  return (
    typeof obj === "object" &&
    obj !== null &&
    typeof (obj as ISyncReadable).read === "function" &&
    typeof (obj as ISyncReadable).canReadMore === "function"
  );
}

/**
 * Type guard to check if an object implements ISyncWritable.
 */
function isISyncWritable(obj: unknown): obj is ISyncWritable {
  return (
    typeof obj === "object" &&
    obj !== null &&
    typeof (obj as ISyncWritable).appendBytes === "function" &&
    typeof (obj as ISyncWritable).appendBytesFrom === "function" &&
    typeof (obj as ISyncWritable).isValid === "function" &&
    typeof (obj as ISyncWritable).canAppendMore === "function"
  );
}

/**
 * Interface for synchronous readable tap operations in Avro serialization.
 */
export interface SyncReadableTapLike {
  /** Returns whether the cursor is positioned within the buffer bounds. */
  isValid(): boolean;
  /** Returns whether more data can be read from the current position. */
  canReadMore(): boolean;

  /** Returns the buffer contents from the start up to the current cursor. */
  getValue(): Uint8Array;

  /** Reads the next byte as a boolean value and advances the cursor. */
  readBoolean(): boolean;
  /** Skips a boolean value by advancing the cursor by one byte. */
  skipBoolean(): void;

  /** Reads a variable-length zig-zag encoded 32-bit signed integer. */
  readInt(): number;
  /** Reads a variable-length zig-zag encoded 64-bit signed integer as bigint. */
  readLong(): bigint;
  /**
   * Reads a zig-zag encoded long that must be a safe integer, such as a length
   * prefix or block count, as a number. Throws a RangeError naming `context`
   * when the value is outside the safe integer range.
   */
  readLength(context: string): number;
  /**
   * Called with an array or map block's item count before the block is read or
   * skipped. A block skipped by its byte size is claimed too, but the blocks
   * nested inside it are never visited, so they are not.
   * @param count The block's item count. It may be beyond the safe integer
   * range, and so rounded, for a map block skipped by its byte size.
   * @param emptyValues How many values each item makes out of no bytes, or 0
   * (the default) when it takes up bytes. Some taps limit these on their own.
   * @throws RangeError when the record's item limit is exceeded.
   */
  claimItems(count: number, emptyValues?: number): void;
  /** Skips a zig-zag encoded 32-bit integer. */
  skipInt(): void;
  /** Skips a zig-zag encoded 64-bit integer. */
  skipLong(): void;

  /** Reads a 32-bit little-endian floating point number. */
  readFloat(): number;
  /** Skips a 32-bit floating point value by advancing four bytes. */
  skipFloat(): void;

  /** Reads a 64-bit little-endian floating point number. */
  readDouble(): number;
  /** Skips a 64-bit floating point value by advancing eight bytes. */
  skipDouble(): void;

  /** Reads a fixed-length byte sequence. */
  readFixed(len: number): Readonly<Uint8Array>;
  /** Skips a fixed-length byte sequence. */
  skipFixed(len: number): void;

  /** Reads a length-prefixed byte sequence. */
  readBytes(): Readonly<Uint8Array>;
  /** Skips a length-prefixed byte sequence. */
  skipBytes(): void;

  /** Reads a length-prefixed UTF-8 string. */
  readString(): string;
  /** Skips a length-prefixed UTF-8 string. */
  skipString(): void;

  /** Compares boolean values from this tap and another. */
  matchBoolean(tap: SyncReadableTapLike): number;
  /** Compares 32-bit integer values from this tap and another. */
  matchInt(tap: SyncReadableTapLike): number;
  /** Compares 64-bit integer values from this tap and another. */
  matchLong(tap: SyncReadableTapLike): number;
  /** Compares 32-bit float values from this tap and another. */
  matchFloat(tap: SyncReadableTapLike): number;
  /** Compares 64-bit double values from this tap and another. */
  matchDouble(tap: SyncReadableTapLike): number;
  /** Compares fixed-length byte sequences from this tap and another. */
  matchFixed(tap: SyncReadableTapLike, len: number): number;
  /** Compares length-prefixed byte sequences from this tap and another. */
  matchBytes(tap: SyncReadableTapLike): number;
  /** Compares length-prefixed strings from this tap and another. */
  matchString(tap: SyncReadableTapLike): number;
}

/**
 * Interface for synchronous writable tap operations in Avro serialization.
 */
export interface SyncWritableTapLike {
  /** Returns whether the tap is valid for writing. */
  isValid(): boolean;

  /** Writes a boolean value as a single byte. */
  writeBoolean(value: boolean): void;

  /** Writes a zig-zag encoded 32-bit signed integer. */
  writeInt(value: number): void;
  /** Writes a zig-zag encoded 64-bit signed integer. */
  writeLong(value: bigint): void;

  /** Writes a 32-bit little-endian floating point number. */
  writeFloat(value: number): void;
  /** Writes a 64-bit little-endian floating point number. */
  writeDouble(value: number): void;

  /** Writes a fixed-length byte sequence. */
  writeFixed(buf: Uint8Array): void;
  /** Writes a length-prefixed byte sequence. */
  writeBytes(buf: Uint8Array): void;
  /** Writes a length-prefixed UTF-8 string. */
  writeString(str: string): void;
  /** Writes raw binary bytes without a length prefix. */
  writeBinary(str: string, len: number): void;
}

/**
 * Synchronous readable tap over an in-memory buffer.
 * Mirrors ReadableTap but without Promises.
 */
export class SyncReadableTap extends TapBase implements SyncReadableTapLike {
  private readonly buffer: ISyncReadable;
  #emptyValuesLeft = MAX_EMPTY_VALUES;

  /**
   * Creates a new SyncReadableTap.
   * @param buf The buffer to read from, either an ArrayBuffer or ISyncReadable.
   * @param pos The initial position in the buffer (default 0).
   */
  constructor(buf: ArrayBuffer | ISyncReadable, pos = 0) {
    super(pos);
    if (buf instanceof ArrayBuffer) {
      this.buffer = new SyncInMemoryReadableBuffer(buf);
    } else if (isISyncReadable(buf)) {
      this.buffer = buf;
    } else {
      throw new TypeError(
        "SyncReadableTap requires an ArrayBuffer or ISyncReadable buffer.",
      );
    }
  }

  /** Returns whether the cursor is positioned within the buffer bounds. */
  isValid(): boolean {
    try {
      this.buffer.read(this.pos, 0);
      return true;
    } catch (err) {
      if (err instanceof ReadBufferError) {
        return false;
      }
      throw err;
    }
  }

  /** Returns whether more data can be read from the current position. */
  canReadMore(): boolean {
    return this.buffer.canReadMore(this.pos);
  }

  /**
   * Limits the values in array items that take no bytes, such as nulls, to 10
   * million in all. There is no other item limit.
   */
  claimItems(count: number, emptyValues = 0): void {
    if (emptyValues > 0) {
      this.#emptyValuesLeft = claimEmptyValues(
        this.#emptyValuesLeft,
        count * emptyValues,
      );
    }
  }

  /** Returns the buffer contents from the start up to the current cursor. */
  getValue(): Uint8Array {
    if (this.pos < 0) {
      throw new ReadBufferError(
        "Tap position is negative.",
        this.pos,
        0,
        0,
      );
    }
    return this.buffer.read(0, this.pos);
  }

  /** Retrieves the byte at the specified position in the buffer. */
  private getByteAt(position: number): number {
    const result = this.buffer.read(position, 1);
    return result[0]!;
  }

  /** Reads the next byte as a boolean value and advances the cursor. */
  readBoolean(): boolean {
    const value = this.getByteAt(this.pos);
    this.pos += 1;
    return !!value;
  }

  /** Skips a boolean value by advancing the cursor by one byte. */
  skipBoolean(): void {
    this.pos += 1;
  }

  /**
   * Reads a variable-length zig-zag encoded 32-bit signed integer.
   * Uses 32-bit math to avoid BigInt overhead for performance.
   *
   * In local benchmarks, this approach is approximately 53% faster than using BigInt operations.
   */
  readInt(): number {
    let pos = this.pos;
    let result = 0;
    let shift = 0;
    let byte: number;
    let bytesRead = 0;

    // Read varint-encoded value using 32-bit arithmetic
    do {
      byte = this.getByteAt(pos++);
      bytesRead++;
      // int32 needs at most 5 bytes (32 bits / 7 bits per byte = 4.57)
      // Check BEFORE accumulating to prevent invalid bitwise operations (shift >= 35)
      if (bytesRead > 5) {
        // Value requires more than 5 bytes, so it exceeds int32 range
        throw new RangeError(
          "Varint requires more than 5 bytes (int32 range exceeded)",
        );
      }
      // On the 5th byte, bits 4-6 must be zero (only bits 0-3 encode valid int32 data)
      if (bytesRead === 5 && (byte & 0x70) !== 0) {
        throw new RangeError(
          "5th byte of varint has bits above 0x0F set (int32 range exceeded)",
        );
      }
      result |= (byte & 0x7f) << shift;
      shift += 7;
    } while ((byte & 0x80) !== 0);

    this.pos = pos;

    // Zig-zag decode: (n >>> 1) ^ -(n & 1)
    const decoded = (result >>> 1) ^ -(result & 1);

    // Note: The 32-bit arithmetic above ensures the result is always within int32 range
    return decoded;
  }

  /**
   * Reads a variable-length zig-zag encoded 64-bit signed integer as bigint.
   *
   * Performance optimization: Uses BigInt.asUintN(64, ...) on each accumulation to signal
   * to V8's Turbofan that these are 64-bit operations, enabling int64 lowering optimizations.
   * See https://groups.google.com/g/v8-reviews/c/SF2tmxAUpB8 and
   * https://v8.dev/blog/bigint#optimization-considerations for details.
   *
   * In local benchmarks, this approach is approximately 13% faster than operations without
   * explicit 64-bit truncation.
   */
  readLong(): bigint {
    let pos = this.pos;
    let shift = 0n;
    let result = 0n;
    let byte: number;

    do {
      byte = this.getByteAt(pos++);
      if (shift >= 64n) {
        throw new RangeError(
          "Varint requires more than 10 bytes (int64 range exceeded)",
        );
      }
      const chunk = BigInt.asUintN(64, BigInt(byte & 0x7f) << shift);
      result = BigInt.asUintN(64, result | chunk);
      shift += 7n;
    } while ((byte & 0x80) !== 0);

    this.pos = pos;

    const shifted = BigInt.asUintN(64, result >> 1n);
    const sign = BigInt.asUintN(64, -(result & 1n));
    return BigInt.asIntN(64, shifted ^ sign);
  }

  /** Skips a zig-zag encoded 32-bit integer by delegating to skipLong. */
  skipInt(): void {
    this.skipLong();
  }

  /** Skips a zig-zag encoded 64-bit integer, advancing past continuation bytes. */
  skipLong(): void {
    let pos = this.pos;
    while (this.getByteAt(pos++) & 0x80) {
      /* no-op */
    }
    this.pos = pos;
  }

  /** Reads a 32-bit little-endian floating point number. */
  readFloat(): number {
    const pos = this.pos;
    this.pos += 4;
    const bytes = this.buffer.read(pos, 4);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    return view.getFloat32(0, true);
  }

  /** Skips a 32-bit floating point value by advancing four bytes. */
  skipFloat(): void {
    this.pos += 4;
  }

  /** Reads a 64-bit little-endian floating point number. */
  readDouble(): number {
    const pos = this.pos;
    this.pos += 8;
    const bytes = this.buffer.read(pos, 8);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    return view.getFloat64(0, true);
  }

  /** Skips a 64-bit floating point value by advancing eight bytes. */
  skipDouble(): void {
    this.pos += 8;
  }

  /** Reads a fixed-length byte sequence. */
  readFixed(len: number): Readonly<Uint8Array> {
    const pos = this.pos;
    this.pos += len;
    return this.buffer.read(pos, len);
  }

  /**
   * Skips a fixed-length byte sequence.
   * @throws RangeError when `len` is negative, as a corrupt length can be.
   */
  skipFixed(len: number): void {
    if (len < 0) {
      throw new RangeError(`Cannot skip a negative length: ${len}`);
    }
    this.pos += len;
  }

  /** Reads a length-prefixed byte sequence. */
  readBytes(): Readonly<Uint8Array> {
    const length = this.readLength("readBytes length");
    return this.readFixed(length);
  }

  /** Skips a length-prefixed byte sequence. */
  skipBytes(): void {
    const len = this.readLength("skipBytes length");
    this.skipFixed(len);
  }

  /**
   * Reads a length prefix as a number. Avro encodes lengths as longs; the
   * 32-bit fast path covers varints up to 4 payload bytes (lengths below
   * 2^27), and wider varints fall back to a full long read from the
   * unchanged cursor position so valid long lengths decode the same as in
   * the async path.
   */
  readLength(context: string): number {
    let pos = this.pos;
    let result = 0;
    let shift = 0;
    let byte: number;
    do {
      byte = this.getByteAt(pos++);
      if (shift >= 28) {
        return bigIntToSafeNumber(this.readLong(), context);
      }
      result |= (byte & 0x7f) << shift;
      shift += 7;
    } while ((byte & 0x80) !== 0);
    this.pos = pos;
    return (result >>> 1) ^ -(result & 1);
  }

  /**
   * Reads a length-prefixed UTF-8 string.
   */
  readString(): string {
    const len = this.readLength("readString length");
    if (len < 0) {
      throw new RangeError(`Invalid negative string length: ${len}`);
    }
    if (len === 0) {
      return "";
    }
    return decodeWithFastPath(this.readFixed(len));
  }

  /** Skips a length-prefixed UTF-8 string. */
  skipString(): void {
    const len = this.readLength("skipString length");
    this.skipFixed(len);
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

  /** Compares length-prefixed strings from this tap and another. */
  matchString(tap: SyncReadableTapLike): number {
    const l1 = this.readLength("matchString length this");
    const b1 = this.readFixed(l1);
    const l2 = tap.readLength("matchString length tap");
    const b2 = tap.readFixed(l2);
    return compareUint8Arrays(b1, b2);
  }
}

/**
 * Synchronous writable tap over an in-memory buffer (Uint8Array / ArrayBuffer).
 * Mirrors WritableTap but without Promises.
 */
/**
 * High-performance synchronous writable tap for Avro serialization.
 *
 * Key optimizations:
 * - Buffer pool pattern: Pre-allocated static buffers eliminate GC pressure
 * - Varint encoding: Direct buffer writing avoids intermediate allocations
 * - ASCII string optimization: Fast path for ASCII strings, encodeInto() for Unicode
 * - Static primitive buffers: Reuse buffers for booleans, floats, and doubles
 *
 * **Shared scratch memory:** the static buffers above are shared by every
 * SyncWritableTap in the process and are passed straight to
 * {@link ISyncWritable.appendBytesFrom}. This is safe because synchronous
 * writes cannot interleave and the {@link ISyncWritable} contract requires
 * buffers to copy the bytes before returning. A custom buffer that keeps a
 * reference to the passed array, or that writes through another
 * SyncWritableTap before copying, would see its bytes overwritten. (The async
 * `WritableTap` cannot rely on this, because its buffers may await
 * before consuming the bytes, so it uses per-instance scratch memory.)
 */
export class SyncWritableTap extends TapBase implements SyncWritableTapLike {
  private readonly buffer: ISyncWritable;

  private static readonly INT_MIN = -2147483648;
  private static readonly INT_MAX = 2147483647;

  // Buffer pool optimization: Pre-allocated static buffers to avoid per-operation allocations
  // Reduces GC pressure and improves performance for hot serialization paths
  private static readonly floatBuffer = new ArrayBuffer(8);
  private static readonly floatView = new DataView(SyncWritableTap.floatBuffer);
  private static readonly float32Bytes = new Uint8Array(
    SyncWritableTap.floatBuffer,
    0,
    4,
  );
  private static readonly float64Bytes = new Uint8Array(
    SyncWritableTap.floatBuffer,
    0,
    8,
  );
  private static readonly trueByte = new Uint8Array([1]);
  private static readonly falseByte = new Uint8Array([0]);

  private static readonly varintBufferLong = new Uint8Array(11); // Max 11 bytes for 64-bit long (2^70 needs 11 bytes)
  private static readonly varintBufferInt = new Uint8Array(5); // Max 5 bytes for zigzag-encoded int32

  // String buffer pool: Pre-allocated buffer for ASCII string encoding
  // Avoids allocations for common ASCII strings up to 1024 characters
  private static readonly stringBuffer = new Uint8Array(1024);
  private static encodedStringBuffer = new Uint8Array(0);
  private static binaryBuffer = new Uint8Array(0);

  /**
   * Creates a new SyncWritableTap.
   * @param buf The buffer to write to, either an ArrayBuffer or ISyncWritable.
   * @param pos The initial position in the buffer (default 0).
   */
  constructor(buf: ArrayBuffer | ISyncWritable, pos = 0) {
    super(pos);
    if (buf instanceof ArrayBuffer) {
      this.buffer = new SyncInMemoryWritableBuffer(buf, pos);
    } else if (isISyncWritable(buf)) {
      this.buffer = buf;
    } else {
      throw new TypeError(
        "SyncWritableTap requires an ArrayBuffer or ISyncWritable buffer.",
      );
    }
  }

  /** Returns whether the tap is valid for writing. */
  isValid(): boolean {
    return this.buffer.isValid();
  }

  /** Appends raw bytes to the buffer and advances the cursor. */
  private appendRawBytes(
    bytes: Uint8Array,
    offset = 0,
    length = bytes.length - offset,
  ): void {
    if (length <= 0) return;
    this.buffer.appendBytesFrom(bytes, offset, length);
    this.pos += length;
  }

  /** Writes a boolean value as a single byte. */
  writeBoolean(value: boolean): void {
    this.appendRawBytes(
      value ? SyncWritableTap.trueByte : SyncWritableTap.falseByte,
    );
  }

  /**
   * Writes a 32-bit integer using zigzag + varint encoding.
   * Uses 32-bit math to avoid BigInt casts for performance.
   *
   * In local benchmarks, this approach is approximately 27% faster than using BigInt operations.
   */
  writeInt(value: number): void {
    if (
      typeof value !== "number" ||
      !Number.isInteger(value) ||
      value < SyncWritableTap.INT_MIN ||
      value > SyncWritableTap.INT_MAX
    ) {
      throw new RangeError(
        `Value ${value} out of range for Avro int (${SyncWritableTap.INT_MIN}..${SyncWritableTap.INT_MAX})`,
      );
    }
    this.writeVarint32ZigZag(value);
  }

  /** Encodes a 32-bit integer using zigzag + varint encoding. */
  private writeVarint32ZigZag(value: number): void {
    // Zigzag encode to an unsigned 32-bit integer:
    // (n << 1) ^ (n >> 31)
    let n = ((value << 1) ^ (value >> 31)) >>> 0;
    let i = 0;
    const buf = SyncWritableTap.varintBufferInt;
    while (n > 0x7f) {
      buf[i++] = (n & 0x7f) | 0x80;
      n >>>= 7;
    }
    buf[i++] = n;
    this.appendRawBytes(buf, 0, i);
  }

  /**
   * Writes a 64-bit integer using zigzag + varint encoding.
   *
   * Performance optimization: Uses BigInt.asUintN(64, ...) to signal to V8's Turbofan
   * that all operations are on 64-bit values, enabling int64 lowering optimizations.
   * See https://groups.google.com/g/v8-reviews/c/SF2tmxAUpB8 and
   * https://v8.dev/blog/bigint#optimization-considerations for details.
   *
   * In local benchmarks, this approach is approximately 31% faster than operations without
   * explicit 64-bit truncation.
   *
   * Note: Input values must be within int64 range (-2^63 to 2^63-1) per Avro spec.
   * Values outside this range will be rejected with a RangeError.
   */
  writeLong(value: bigint): void {
    const INT64_MIN = -9223372036854775808n;
    const INT64_MAX = 9223372036854775807n;

    if (value < INT64_MIN || value > INT64_MAX) {
      throw new RangeError(
        `Value ${value} out of range for Avro long (${INT64_MIN}..${INT64_MAX})`,
      );
    }

    let n: bigint;
    if (value < 0n) {
      const absVal = BigInt.asUintN(64, -value);
      const shifted = BigInt.asUintN(64, absVal << 1n);
      n = BigInt.asUintN(64, shifted - 1n);
    } else {
      n = BigInt.asUintN(64, value << 1n);
    }

    let i = 0;
    const buf = SyncWritableTap.varintBufferLong;
    while (n >= 0x80n) {
      buf[i++] = Number(n & 0x7fn) | 0x80;
      n = BigInt.asUintN(64, n >> 7n);
    }
    buf[i++] = Number(n);
    this.appendRawBytes(buf, 0, i);
  }

  /** Writes a 32-bit little-endian floating point number. */
  writeFloat(value: number): void {
    SyncWritableTap.floatView.setFloat32(0, value, true);
    this.appendRawBytes(SyncWritableTap.float32Bytes);
  }

  /** Writes a 64-bit little-endian floating point number. */
  writeDouble(value: number): void {
    SyncWritableTap.floatView.setFloat64(0, value, true);
    this.appendRawBytes(SyncWritableTap.float64Bytes);
  }

  /** Writes a fixed-length byte sequence. */
  writeFixed(buf: Uint8Array): void {
    if (buf.length === 0) return;
    this.appendRawBytes(buf, 0, buf.length);
  }

  /** Writes a length-prefixed byte sequence. */
  writeBytes(buf: Uint8Array): void {
    const len = buf.length;
    // Use writeInt for lengths that fit in 32-bit range (avoids BigInt overhead)
    if (len <= 0x7FFFFFFF) {
      this.writeInt(len);
    } else {
      this.writeLong(BigInt(len));
    }
    this.writeFixed(buf);
  }

  /**
   * Writes a UTF-8 encoded string with length prefix.
   *
   * Optimizations:
   * - ASCII fast path: Direct charCodeAt() loop for ASCII strings (most common)
   * - Unicode optimization: Uses TextEncoder.encodeInto() for zero-copy encoding
   * - Buffer pool: Reuses stringBuffer to avoid allocations
   * - Size estimation: Conservative UTF-8 size prediction (2x chars)
   *
   * Performance: ASCII strings ~800ns, Unicode strings ~1µs with encodeInto()
   * Rationale: ASCII dominates real-world usage, Unicode needs zero-copy encoding
   */
  writeString(str: string): void {
    const strLen = str.length;

    // Hybrid approach: ASCII fast path + encodeInto() for Unicode
    if (strLen <= 1024) {
      // Check if string is ASCII (single pass detection)
      const buf = SyncWritableTap.stringBuffer;
      let i = 0;
      for (; i < strLen; i++) {
        const code = str.charCodeAt(i);
        if (code > 127) {
          break;
        }
        buf[i] = code;
      }

      if (i === strLen) {
        // Fast ASCII path: direct charCodeAt() encoding
        // Avoids TextEncoder overhead for common ASCII strings
        // In this path, encoded length == strLen, so it can fit in an int.
        this.writeInt(strLen);
        if (strLen > 0) {
          this.appendRawBytes(buf, 0, strLen);
        }
        return;
      }
    }

    // Fallback for large or complex strings
    const estimatedSize = strLen * 3 + 4;
    let encodedBuffer = SyncWritableTap.ensureEncodedStringBuffer(
      estimatedSize,
    );
    let result = encoder.encodeInto(str, encodedBuffer);
    if (result.read !== strLen) {
      encodedBuffer = SyncWritableTap.ensureEncodedStringBuffer(strLen * 4 + 8);
      result = encoder.encodeInto(str, encodedBuffer);
      if (result.read !== strLen) {
        throw new Error(
          "TextEncoder.encodeInto failed to consume the entire string.",
        );
      }
    }
    if (result.written > SyncWritableTap.INT_MAX) {
      this.writeLong(BigInt(result.written));
    } else {
      this.writeInt(result.written);
    }
    this.appendRawBytes(encodedBuffer, 0, result.written);
  }

  /** Writes raw binary bytes without a length prefix. */
  writeBinary(str: string, len: number): void {
    if (len <= 0) return;
    const bytes = SyncWritableTap.ensureBinaryBuffer(len);
    for (let i = 0; i < len; i++) {
      bytes[i] = str.charCodeAt(i) & 0xff;
    }
    this.appendRawBytes(bytes, 0, len);
  }

  /** Ensures the encoded string buffer is at least minSize bytes. */
  private static ensureEncodedStringBuffer(minSize: number): Uint8Array {
    if (SyncWritableTap.encodedStringBuffer.length < minSize) {
      SyncWritableTap.encodedStringBuffer = new Uint8Array(minSize);
    }
    return SyncWritableTap.encodedStringBuffer;
  }

  /** Ensures the binary buffer is at least size bytes. */
  private static ensureBinaryBuffer(size: number): Uint8Array {
    if (SyncWritableTap.binaryBuffer.length < size) {
      SyncWritableTap.binaryBuffer = new Uint8Array(size);
    }
    return SyncWritableTap.binaryBuffer;
  }
}
