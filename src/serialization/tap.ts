import { compareNumbers } from "./compare_numbers.ts";
import { bigIntToSafeNumber } from "./conversion.ts";
import { compareUint8Arrays } from "./compare_bytes.ts";
import { decodeWithFastPath, encode } from "./text_encoding.ts";
import {
  claimEmptyValues,
  MAX_EMPTY_VALUES,
} from "./internal/empty_value_limit.ts";
import type { IReadableBuffer, IWritableBuffer } from "./buffers/buffer.ts";
import { ReadBufferError, WriteBufferError } from "./buffers/buffer_error.ts";
import {
  InMemoryReadableBuffer,
  InMemoryWritableBuffer,
} from "./buffers/in_memory_buffer.ts";

/**
 * Interface for readable tap operations in Avro serialization.
 */
export interface ReadableTapLike {
  /**
   * Returns whether the cursor is positioned within the buffer bounds.
   */
  isValid(): Promise<boolean>;
  /**
   * Returns whether more data can be read from the current position without advancing the cursor.
   */
  canReadMore(): Promise<boolean>;
  /**
   * Returns the buffer contents from the start up to the current cursor.
   * @throws ReadBufferError if the cursor has advanced past the buffer length.
   */
  getValue(): Promise<Uint8Array>;
  /**
   * Reads the next byte as a boolean value and advances the cursor by one byte.
   */
  readBoolean(): Promise<boolean>;
  /**
   * Skips a boolean value by advancing the cursor by one byte.
   */
  skipBoolean(): void;
  /**
   * Reads a variable-length zig-zag encoded 32-bit signed integer.
   */
  readInt(): Promise<number>;
  /**
   * Reads a variable-length zig-zag encoded 64-bit signed integer as bigint.
   */
  readLong(): Promise<bigint>;
  /**
   * Called with an array or map block's item count before the block is read or
   * skipped. A block skipped by its byte size is claimed too, but the blocks
   * nested inside it are never visited, so they are not. A tap without it has no
   * item limit, so a few bytes of corrupt data can fill the memory.
   * @param count The block's item count. It may be beyond the safe integer
   * range, and so rounded, for a map block skipped by its byte size.
   * @param emptyValues How many values each item makes out of no bytes, or 0
   * (the default) when it takes up bytes.
   * @throws RangeError when an item limit is exceeded.
   */
  claimItems?(count: number, emptyValues?: number): void;
  /**
   * Skips a zig-zag encoded 32-bit integer by delegating to `skipLong`.
   */
  skipInt(): Promise<void>;
  /**
   * Skips a zig-zag encoded 64-bit integer, advancing past continuation bytes.
   */
  skipLong(): Promise<void>;
  /**
   * Reads a 32-bit little-endian floating point number.
   * @throws ReadBufferError if the read would exceed the buffer.
   */
  readFloat(): Promise<number>;
  /**
   * Skips a 32-bit floating point value by advancing four bytes.
   */
  skipFloat(): void;
  /**
   * Reads a 64-bit little-endian floating point number.
   * @throws ReadBufferError if the read would exceed the buffer.
   */
  readDouble(): Promise<number>;
  /**
   * Skips a 64-bit floating point value by advancing eight bytes.
   */
  skipDouble(): void;
  /**
   * Reads a fixed-length byte sequence into a new buffer.
   * @param len Number of bytes to read.
   * @throws ReadBufferError if the read exceeds the buffer.
   */
  readFixed(len: number): Promise<Readonly<Uint8Array>>;
  /**
   * Skips a fixed-length byte sequence.
   * @param len Number of bytes to skip.
   */
  skipFixed(len: number): void;
  /**
   * Reads a length-prefixed byte sequence.
   * @throws ReadBufferError if insufficient data remains.
   */
  readBytes(): Promise<Readonly<Uint8Array>>;
  /**
   * Skips a length-prefixed byte sequence.
   */
  skipBytes(): Promise<void>;
  /**
   * Reads a length-prefixed UTF-8 string.
   * @throws ReadBufferError when the buffer is exhausted prematurely.
   */
  readString(): Promise<string>;
  /**
   * Skips a length-prefixed UTF-8 string.
   */
  skipString(): Promise<void>;
  /**
   * Compares the next boolean value with the one from another tap.
   * @param tap Tap to compare against; both cursors advance.
   * @returns 0 when equal, negative when this tap's value is false and the other true, positive otherwise.
   */
  matchBoolean(tap: ReadableTapLike): Promise<number>;
  /**
   * Compares the next zig-zag encoded 32-bit integer with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchInt(tap: ReadableTapLike): Promise<number>;
  /**
   * Compares the next zig-zag encoded 64-bit integer with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchLong(tap: ReadableTapLike): Promise<number>;
  /**
   * Compares the next 32-bit float value with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchFloat(tap: ReadableTapLike): Promise<number>;
  /**
   * Compares the next 64-bit float value with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchDouble(tap: ReadableTapLike): Promise<number>;
  /**
   * Compares fixed-length byte sequences from this tap and another tap.
   * @param tap Tap to compare against; both cursors advance by `len`.
   * @param len Number of bytes to compare.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchFixed(tap: ReadableTapLike, len: number): Promise<number>;
  /**
   * Compares length-prefixed byte sequences from this tap and another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  matchBytes(tap: ReadableTapLike): Promise<number>;
  /** Matches a string value. */
  matchString(tap: ReadableTapLike): Promise<number>;
}

/**
 * Interface for writable tap operations compatible with Avro binary serialization.
 */
export interface WritableTapLike {
  /**
   * Returns whether the tap is valid for writing.
   */
  isValid(): Promise<boolean>;
  /**
   * Writes a boolean value as a single byte.
   * @param value The boolean value to write.
   */
  writeBoolean(value: boolean): Promise<void>;
  /**
   * Writes a zig-zag encoded 32-bit signed integer.
   * @param value The integer value to write.
   */
  writeInt(value: number): Promise<void>;
  /**
   * Writes a zig-zag encoded 64-bit signed integer.
   * @param value The bigint value to write.
   */
  writeLong(value: bigint): Promise<void>;
  /**
   * Writes a 32-bit little-endian floating point number.
   * @param value The float value to write.
   */
  writeFloat(value: number): Promise<void>;
  /**
   * Writes a 64-bit little-endian floating point number.
   * @param value The double value to write.
   */
  writeDouble(value: number): Promise<void>;
  /**
   * Writes a fixed-length byte sequence from the provided buffer.
   * @param buf Source buffer to copy from.
   */
  writeFixed(buf: Uint8Array): Promise<void>;
  /**
   * Writes a length-prefixed byte sequence backed by the provided buffer.
   * @param buf The bytes to write.
   */
  writeBytes(buf: Uint8Array): Promise<void>;
  /**
   * Writes a length-prefixed UTF-8 string.
   * @param str The string to encode and write.
   */
  writeString(str: string): Promise<void>;
  /**
   * Writes a binary string as raw bytes without a length prefix.
   * @param str Source string containing binary data.
   * @param len Number of bytes from the string to write.
   */
  writeBinary(str: string, len: number): Promise<void>;
}

function assertValidPosition(pos: number, isWritable = false): void {
  if (
    !Number.isFinite(pos) || !Number.isInteger(pos) || pos < 0 ||
    Math.abs(pos) > Number.MAX_SAFE_INTEGER
  ) {
    const message =
      "Tap position must be an integer within the safe number range.";
    if (isWritable) {
      throw new WriteBufferError(message, pos, 0, 0);
    } else {
      throw new ReadBufferError(message, pos, 0, 0);
    }
  }
}

function isIReadableBuffer(value: unknown): value is IReadableBuffer {
  return typeof value === "object" && value !== null &&
    typeof (value as IReadableBuffer).read === "function" &&
    typeof (value as IReadableBuffer).canReadMore === "function";
}

function isIWritable(value: unknown): value is IWritableBuffer {
  return typeof value === "object" && value !== null &&
    typeof (value as IWritableBuffer).appendBytes === "function" &&
    typeof (value as IWritableBuffer).isValid === "function";
}

/** Scratch memory owned by a single {@link WritableTap}. */
interface WriteScratch {
  /** DataView over the whole scratch buffer, for float encoding. */
  view: DataView;
  /** The whole scratch buffer, for varint encoding. */
  bytes: Uint8Array;
  /** First byte of the scratch buffer, for booleans. */
  oneByte: Uint8Array;
  /** First four bytes of the scratch buffer, for floats. */
  float32Bytes: Uint8Array;
  /** First eight bytes of the scratch buffer, for doubles. */
  float64Bytes: Uint8Array;
}

/** Abstract base class for tap implementations that manage buffer position. */
export abstract class TapBase {
  /** The current position in the buffer. */
  protected pos: number;

  /** Initializes the tap with the given position. */
  protected constructor(pos: number) {
    this.pos = pos;
  }

  /**
   * Returns the current cursor position within the buffer.
   */
  getPos(): number {
    return this.pos;
  }

  /**
   * Resets the cursor to the beginning of the buffer.
   */
  _testOnlyResetPos(): void {
    this.pos = 0;
  }
}

/**
 * Binary tap that exposes Avro-compatible read helpers on top of a readable buffer.
 */
export class ReadableTap extends TapBase implements ReadableTapLike {
  /** The readable buffer backing this tap. */
  protected readonly buffer: IReadableBuffer;
  #lengthHint?: number;
  #emptyValuesLeft = MAX_EMPTY_VALUES;

  /** Creates a new ReadableTap with the given buffer and initial position. */
  constructor(buf: ArrayBuffer | IReadableBuffer, pos = 0) {
    assertValidPosition(pos);
    let buffer: IReadableBuffer;
    let lengthHint: number | undefined;
    if (buf instanceof ArrayBuffer) {
      buffer = new InMemoryReadableBuffer(buf);
      lengthHint = buf.byteLength;
    } else if (isIReadableBuffer(buf)) {
      buffer = buf;
    } else {
      throw new TypeError(
        "ReadableTap requires an ArrayBuffer or IReadableBuffer.",
      );
    }
    super(pos);
    this.buffer = buffer;
    this.#lengthHint = lengthHint;
  }

  /**
   * Returns whether the cursor is positioned within the buffer bounds.
   */
  async isValid(): Promise<boolean> {
    try {
      await this.buffer.read(this.pos, 0);
      return true;
    } catch (err) {
      if (err instanceof ReadBufferError) {
        return false;
      }
      throw err;
    }
  }

  /**
   * Returns whether more data can be read from the current position without advancing the cursor.
   */
  async canReadMore(): Promise<boolean> {
    return await this.buffer.canReadMore(this.pos);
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

  /**
   * Returns a defensive copy of the current buffer for testing purposes.
   */
  async _testOnlyBuf(): Promise<Uint8Array> {
    const readLength = this.#lengthHint ?? this.pos;
    if (readLength <= 0) {
      return new Uint8Array();
    }
    const bytes = await this.buffer.read(0, readLength);
    return bytes.slice();
  }

  /**
   * Returns the buffer contents from the start up to the current cursor.
   * @throws ReadBufferError if the cursor has advanced past the buffer length.
   */
  async getValue(): Promise<Uint8Array> {
    return await this.buffer.read(0, this.pos);
  }

  /** Retrieves the byte at the specified position in the buffer. */
  private async getByteAt(position: number): Promise<number> {
    const bytes = await this.buffer.read(position, 1);
    return bytes[0];
  }

  /**
   * Reads the next byte as a boolean value and advances the cursor by one byte.
   */
  async readBoolean(): Promise<boolean> {
    const value = await this.getByteAt(this.pos);
    this.pos += 1;
    return !!value;
  }

  /**
   * Skips a boolean value by advancing the cursor by one byte.
   */
  skipBoolean(): void {
    this.pos++;
  }

  /**
   * Reads a variable-length zig-zag encoded 32-bit signed integer.
   * Uses 32-bit math to avoid BigInt overhead for performance.
   *
   * In local benchmarks, this approach is approximately 53% faster than using BigInt operations.
   */
  async readInt(): Promise<number> {
    let pos = this.pos;
    let result = 0;
    let shift = 0;
    let byte: number;
    let bytesRead = 0;

    // Read varint-encoded value using 32-bit arithmetic
    do {
      byte = await this.getByteAt(pos++);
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
  async readLong(): Promise<bigint> {
    let pos = this.pos;
    let shift = 0n;
    let result = 0n;
    let byte: number;

    do {
      byte = await this.getByteAt(pos++);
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

  /**
   * Skips a zig-zag encoded 32-bit integer by delegating to `skipLong`.
   */
  async skipInt(): Promise<void> {
    await this.skipLong();
  }

  /**
   * Skips a zig-zag encoded 64-bit integer, advancing past continuation bytes.
   */
  async skipLong(): Promise<void> {
    let pos = this.pos;
    while ((await this.getByteAt(pos++)) & 0x80) {
      /* no-op */
    }
    this.pos = pos;
  }

  /**
   * Reads a 32-bit little-endian floating point number.
   * @throws ReadBufferError if the read would exceed the buffer.
   */
  async readFloat(): Promise<number> {
    const pos = this.pos;
    this.pos += 4;
    const bytes = await this.buffer.read(pos, 4);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    return view.getFloat32(0, true);
  }

  /**
   * Skips a 32-bit floating point value by advancing four bytes.
   */
  skipFloat(): void {
    this.pos += 4;
  }

  /**
   * Reads a 64-bit little-endian floating point number.
   * @throws ReadBufferError if the read would exceed the buffer.
   */
  async readDouble(): Promise<number> {
    const pos = this.pos;
    this.pos += 8;
    const bytes = await this.buffer.read(pos, 8);
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    return view.getFloat64(0, true);
  }

  /**
   * Skips a 64-bit floating point value by advancing eight bytes.
   */
  skipDouble(): void {
    this.pos += 8;
  }

  /**
   * Reads a fixed-length byte sequence into a new buffer.
   * @param len Number of bytes to read.
   * @throws ReadBufferError if the read exceeds the buffer.
   */
  async readFixed(len: number): Promise<Readonly<Uint8Array>> {
    const pos = this.pos;
    this.pos += len;
    return await this.buffer.read(pos, len);
  }

  /**
   * Skips a fixed-length byte sequence.
   * @param len Number of bytes to skip.
   * @throws RangeError when `len` is negative, as a corrupt length can be.
   */
  skipFixed(len: number): void {
    if (len < 0) {
      throw new RangeError(`Cannot skip a negative length: ${len}`);
    }
    this.pos += len;
  }

  /**
   * Reads a length-prefixed byte sequence.
   * @throws ReadBufferError if insufficient data remains.
   */
  async readBytes(): Promise<Readonly<Uint8Array>> {
    const length = bigIntToSafeNumber(
      await this.readLong(),
      "readBytes length",
    );
    return await this.readFixed(length);
  }

  /**
   * Skips a length-prefixed byte sequence.
   */
  async skipBytes(): Promise<void> {
    const len = bigIntToSafeNumber(await this.readLong(), "skipBytes length");
    this.skipFixed(len);
  }

  /**
   * Skips a length-prefixed UTF-8 string.
   */
  async skipString(): Promise<void> {
    const len = bigIntToSafeNumber(await this.readLong(), "skipString length");
    this.skipFixed(len);
  }

  /**
   * Reads a length-prefixed UTF-8 string.
   * @throws ReadBufferError when the buffer is exhausted prematurely.
   */
  async readString(): Promise<string> {
    const len = bigIntToSafeNumber(await this.readLong(), "readString length");
    const bytes = await this.readFixed(len);
    return decodeWithFastPath(bytes);
  }

  /**
   * Compares the next boolean value with the one from another tap.
   * @param tap Tap to compare against; both cursors advance.
   * @returns 0 when equal, negative when this tap's value is false and the other true, positive otherwise.
   */
  async matchBoolean(tap: ReadableTapLike): Promise<number> {
    const val1 = await this.readBoolean();
    const val2 = await tap.readBoolean();
    return Number(val1) - Number(val2);
  }

  /**
   * Compares the next zig-zag encoded 32-bit integer with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchInt(tap: ReadableTapLike): Promise<number> {
    return await this.matchLong(tap);
  }

  /**
   * Compares the next zig-zag encoded 64-bit integer with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchLong(tap: ReadableTapLike): Promise<number> {
    const n1 = await this.readLong();
    const n2 = await tap.readLong();
    return n1 === n2 ? 0 : (n1 < n2 ? -1 : 1);
  }

  /**
   * Compares the next 32-bit float value with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchFloat(tap: ReadableTapLike): Promise<number> {
    const n1 = await this.readFloat();
    const n2 = await tap.readFloat();
    return compareNumbers(n1, n2);
  }

  /**
   * Compares the next 64-bit float value with another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchDouble(tap: ReadableTapLike): Promise<number> {
    const n1 = await this.readDouble();
    const n2 = await tap.readDouble();
    return compareNumbers(n1, n2);
  }

  /**
   * Compares fixed-length byte sequences from this tap and another tap.
   * @param tap Tap to compare against; both cursors advance by `len`.
   * @param len Number of bytes to compare.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchFixed(tap: ReadableTapLike, len: number): Promise<number> {
    const fixed1 = await this.readFixed(len);
    const fixed2 = await tap.readFixed(len);
    return compareUint8Arrays(fixed1, fixed2);
  }

  /**
   * Compares length-prefixed byte sequences from this tap and another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchBytes(tap: ReadableTapLike): Promise<number> {
    return await this.matchString(tap);
  }

  /**
   * Compares length-prefixed UTF-8 strings read from this tap and another tap.
   * @returns Comparison result using -1/0/1 semantics.
   */
  async matchString(tap: ReadableTapLike): Promise<number> {
    const l1 = bigIntToSafeNumber(
      await this.readLong(),
      "matchString length this",
    );
    const bytes1 = await this.readFixed(l1);
    const l2 = bigIntToSafeNumber(
      await tap.readLong(),
      "matchString length tap",
    );
    const bytes2 = await tap.readFixed(l2);
    return compareUint8Arrays(bytes1, bytes2);
  }
}

/**
 * Binary tap that exposes Avro-compatible write helpers on top of a writable buffer.
 *
 * **Concurrency:**
 *
 * WritableTap keeps no static or module-level state. Each instance encodes
 * numbers and booleans into its own scratch memory and reuses that memory
 * only after the previous {@link IWritableBuffer.appendBytes} call has
 * settled, which the `appendBytes` ownership contract makes safe. Separate
 * WritableTap instances can therefore be written in parallel, including over
 * stream-backed buffers whose sinks keep chunks by reference.
 *
 * Concurrent writes to the *same* tap (or to the same underlying buffer from
 * several taps) remain unsupported: the cursor and the order of the appended
 * bytes are only defined when each write is awaited before the next begins.
 *
 * ```typescript
 * // ✅ SAFE: Sequential writes to one tap
 * await tap1.writeInt(42);
 * await tap1.writeInt(43);
 *
 * // ✅ SAFE: Parallel writes to separate taps over separate buffers
 * await Promise.all([tap1.writeInt(42), tap2.writeInt(43)]);
 *
 * // ❌ UNSUPPORTED: Overlapping writes to the same tap
 * await Promise.all([tap1.writeInt(42), tap1.writeInt(43)]);
 * ```
 *
 * Byte arrays supplied by callers (to `writeFixed` or `writeBytes`) are passed
 * to the buffer as-is; callers must not mutate them until the returned promise
 * resolves. After that, the buffer contract guarantees the written bytes no
 * longer depend on the caller's array.
 */
export class WritableTap extends TapBase implements WritableTapLike {
  /** The writable buffer backing this tap. */
  private readonly buffer: IWritableBuffer;

  /**
   * Per-instance scratch memory for varints, floats, doubles, and booleans,
   * created on first use. Allocating a backing store per write is far slower
   * than reusing one, and a per-instance buffer keeps separate taps from ever
   * sharing memory. A view of it is only reused after the `appendBytes` call
   * that received it has settled.
   */
  private scratch?: WriteScratch;

  /**
   * Creates a new WritableTap instance.
   * @param buf The buffer to write to, either an ArrayBuffer or IWritableBuffer.
   * @param pos The initial position in the buffer (default 0).
   */
  constructor(buf: ArrayBuffer | IWritableBuffer, pos = 0) {
    assertValidPosition(pos, true);
    let buffer: IWritableBuffer;
    if (buf instanceof ArrayBuffer) {
      buffer = new InMemoryWritableBuffer(buf, pos);
    } else if (isIWritable(buf)) {
      buffer = buf;
    } else {
      throw new TypeError(
        "WritableTap requires an ArrayBuffer or IWritableBuffer.",
      );
    }
    super(pos);
    this.buffer = buffer;
  }

  /**
   * Appends raw bytes to the buffer and advances the cursor.
   * @param bytes The bytes to append.
   */
  private async appendRawBytes(bytes: Uint8Array): Promise<void> {
    if (bytes.length === 0) {
      return;
    }
    this.pos += bytes.length;
    await this.buffer.appendBytes(bytes);
  }

  /** Checks if the buffer is valid. */
  async isValid(): Promise<boolean> {
    return await this.buffer.isValid();
  }

  /**
   * Writes a boolean value as a single byte and advances the cursor.
   * @param value Boolean value to write.
   */
  async writeBoolean(value: boolean): Promise<void> {
    const scratch = this.getScratch();
    scratch.bytes[0] = value ? 1 : 0;
    await this.appendRawBytes(scratch.oneByte);
  }

  /**
   * Writes a zig-zag encoded 32-bit signed integer.
   * Uses a 32-bit zig-zag + varint path to avoid BigInt casts for performance.
   * Encodes into this tap's scratch memory to avoid allocations.
   *
   * In local benchmarks, this approach is approximately 27% faster than using BigInt operations.
   *
   * @param n Integer value to write.
   */
  async writeInt(n: number): Promise<void> {
    if (
      typeof n !== "number" ||
      !Number.isInteger(n) ||
      n < -2147483648 ||
      n > 2147483647
    ) {
      throw new RangeError(
        `Value ${n} out of range for Avro int (-2147483648..2147483647)`,
      );
    }
    // Zigzag encode to an unsigned 32-bit integer:
    // (n << 1) ^ (n >> 31)
    let value = ((n << 1) ^ (n >> 31)) >>> 0;
    const buf = this.getScratch().bytes;
    let i = 0;
    while (value > 0x7f) {
      buf[i++] = (value & 0x7f) | 0x80;
      value >>>= 7;
    }
    buf[i++] = value;
    await this.appendRawBytes(buf.subarray(0, i));
  }

  /**
   * Writes a zig-zag encoded 64-bit signed integer.
   * Encodes into this tap's scratch memory to avoid allocations.
   *
   * Performance optimization: Uses BigInt.asUintN(64, ...) to signal to V8's Turbofan that
   * all operations are on 64-bit values, enabling int64 lowering optimizations.
   * See https://groups.google.com/g/v8-reviews/c/SF2tmxAUpB8 and
   * https://v8.dev/blog/bigint#optimization-considerations for details.
   *
   * In local benchmarks, this approach is approximately 31% faster than operations without
   * explicit 64-bit truncation.
   *
   * Note: Input values must be within the int64 range (-2^63 to 2^63-1) per Avro spec.
   * Values outside this range will be rejected with a RangeError.
   *
   * @param value BigInt value to write (must be valid int64).
   */
  async writeLong(value: bigint): Promise<void> {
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
    const buf = this.getScratch().bytes;
    while (n >= 0x80n) {
      buf[i++] = Number(n & 0x7fn) | 0x80;
      n = BigInt.asUintN(64, n >> 7n);
    }
    buf[i++] = Number(n);
    await this.appendRawBytes(buf.subarray(0, i));
  }

  /**
   * Writes a 32-bit little-endian floating point number.
   * Encodes into this tap's scratch memory to avoid allocations.
   * @param value Float to write.
   */
  async writeFloat(value: number): Promise<void> {
    const scratch = this.getScratch();
    scratch.view.setFloat32(0, value, true);
    await this.appendRawBytes(scratch.float32Bytes);
  }

  /**
   * Writes a 64-bit little-endian floating point number.
   * Encodes into this tap's scratch memory to avoid allocations.
   * @param value Double precision value to write.
   */
  async writeDouble(value: number): Promise<void> {
    const scratch = this.getScratch();
    scratch.view.setFloat64(0, value, true);
    await this.appendRawBytes(scratch.float64Bytes);
  }

  /** Returns this tap's scratch memory, creating it on first use. */
  private getScratch(): WriteScratch {
    if (this.scratch === undefined) {
      // Max 11 bytes for a 64-bit varint (2^70 needs 11 bytes); rounded up.
      const buffer = new ArrayBuffer(16);
      const bytes = new Uint8Array(buffer);
      this.scratch = {
        view: new DataView(buffer),
        bytes,
        oneByte: bytes.subarray(0, 1),
        float32Bytes: bytes.subarray(0, 4),
        float64Bytes: bytes.subarray(0, 8),
      };
    }
    return this.scratch;
  }

  /**
   * Writes a fixed-length byte sequence from the provided buffer.
   * @param buf Source buffer to copy from.
   */
  async writeFixed(buf: Uint8Array): Promise<void> {
    if (buf.length === 0) {
      return;
    }
    await this.appendRawBytes(buf);
  }

  /**
   * Writes a length-prefixed byte sequence backed by the provided buffer.
   * @param buf Bytes to write.
   */
  async writeBytes(buf: Uint8Array): Promise<void> {
    const len = buf.length;
    // Use writeInt for lengths that fit in 32-bit range (avoids BigInt overhead)
    if (len <= 0x7FFFFFFF) {
      await this.writeInt(len);
    } else {
      await this.writeLong(BigInt(len));
    }
    await this.writeFixed(buf);
  }

  /**
   * Writes a length-prefixed UTF-8 string.
   * @param str String to encode and write.
   */
  async writeString(str: string): Promise<void> {
    const encoded = encode(str);
    const len = encoded.length;
    // Use writeInt for lengths that fit in 32-bit range (avoids BigInt overhead)
    if (len <= 0x7FFFFFFF) {
      await this.writeInt(len);
    } else {
      await this.writeLong(BigInt(len));
    }
    await this.writeFixed(encoded);
  }

  /**
   * Writes a binary string as raw bytes without a length prefix.
   * @param str Source string containing binary data.
   * @param len Number of bytes from the string to write.
   */
  async writeBinary(str: string, len: number): Promise<void> {
    if (len <= 0) {
      return;
    }
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i++) {
      bytes[i] = str.charCodeAt(i) & 0xff;
    }
    await this.appendRawBytes(bytes);
  }
}
