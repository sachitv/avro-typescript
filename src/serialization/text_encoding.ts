/**
 * Text encoding utilities with performance optimizations.
 *
 * Optimizations:
 * - Export encoder for direct encodeInto() access (browser equivalent of utf8Write)
 * - encodeInto() provides zero-copy UTF-8 encoding for modern browsers
 * - Used in writeString() for Unicode string optimization
 */
export const encoder = new TextEncoder();
// A leading U+FEFF is part of the string. By default it is taken for a byte
// order mark and dropped.
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
const strictDecoder = new TextDecoder("utf-8", {
  ignoreBOM: true,
  fatal: true,
});

/**
 * Encodes a string into a Uint8Array using UTF-8 encoding.
 * @param input The string to encode.
 * @returns A Uint8Array representing the encoded string.
 */
export const encode = (input: string): Uint8Array => encoder.encode(input);

/**
 * Returns the number of bytes needed to encode a string as UTF-8.
 *
 * This is equivalent to `encode(input).length` but avoids allocating a
 * `Uint8Array`.
 */
export function utf8ByteLength(input: string): number {
  let length = 0;

  for (let index = 0; index < input.length; index++) {
    const codeUnit = input.charCodeAt(index);

    if (codeUnit < 0x80) {
      length += 1;
      continue;
    }

    if (codeUnit < 0x800) {
      length += 2;
      continue;
    }

    if (codeUnit >= 0xd800 && codeUnit <= 0xdbff) {
      const nextCodeUnit = input.charCodeAt(index + 1);
      if (nextCodeUnit >= 0xdc00 && nextCodeUnit <= 0xdfff) {
        // Valid surrogate pair => code point >= 0x10000.
        length += 4;
        index++;
        continue;
      }
      // Unpaired high surrogate; TextEncoder encodes this as U+FFFD.
      length += 3;
      continue;
    }

    if (codeUnit >= 0xdc00 && codeUnit <= 0xdfff) {
      // Unpaired low surrogate; TextEncoder encodes this as U+FFFD.
      length += 3;
      continue;
    }

    length += 3;
  }

  return length;
}

/**
 * Decodes a Uint8Array into a string using UTF-8 encoding.
 * @param bytes The Uint8Array to decode.
 * @returns The decoded string.
 */
export const decode = (bytes: Uint8Array): string => decoder.decode(bytes);

/**
 * Decodes a value written as Avro `bytes` into a string.
 *
 * The specification lets `bytes` be read as a `string`, but does not say what
 * to do with bytes that are not UTF-8. Those are an error, as replacing them
 * would change the data without a sign of it.
 * @param bytes The Uint8Array to decode.
 * @returns The decoded string.
 * @throws Error when the bytes are not valid UTF-8, or too many for a string.
 */
export function decodeBytesAsString(bytes: Uint8Array): string {
  try {
    return strictDecoder.decode(bytes);
  } catch (cause) {
    const reason = (cause as Error).message;
    throw new Error(`Cannot read bytes as a string: ${reason}`, { cause });
  }
}

/** `Buffer.prototype.utf8Slice` of Node.js, which decodes a range of `this`. */
export type Utf8Slice = (
  this: Uint8Array,
  start: number,
  end: number,
) => string;

/**
 * Returns the native UTF-8 decoder of the runtime's `Buffer`, or undefined when
 * there is none. Node.js, Deno and Bun have it, but do not document it. It gives
 * the same strings as `TextDecoder`, also for invalid UTF-8.
 *
 * It is looked up, as importing `node:buffer` would break browsers, and taken
 * from the runtime itself, so that a polyfill is not used. As it is not
 * documented, it is tried once on a sample, and not used if the result is wrong.
 *
 * A bundler may add a stand-in for `process` or for this module. Whatever that
 * does, such as throw, this returns undefined and does not throw.
 */
export function lookUpUtf8Slice(): Utf8Slice | undefined {
  const { process } = globalThis as {
    process?: { getBuiltinModule?: (name: string) => unknown };
  };
  try {
    const module = process?.getBuiltinModule?.("node:buffer") as {
      Buffer: { prototype: { utf8Slice: Utf8Slice } };
    };
    const { utf8Slice } = module.Buffer.prototype;
    return canDecode(utf8Slice) ? utf8Slice : undefined;
  } catch {
    return undefined;
  }
}

/** Tries a decoder on part of a plain array: text, a U+FEFF and invalid bytes. */
function canDecode(utf8Slice: Utf8Slice): boolean {
  const bytes = encode("-\ufeffaé€🚀-\u0000--");
  bytes[bytes.length - 2] = 0xff;
  const end = bytes.length - 1;
  return utf8Slice.call(bytes, 1, end) ===
    decoder.decode(bytes.subarray(1, end));
}

let knownUtf8Slice: Utf8Slice | undefined;
let isUtf8SliceKnown = false;

/**
 * Like {@link lookUpUtf8Slice}, but only looks the first time. That is not done
 * when this module loads, as in Deno it takes about 12 ms.
 */
function getUtf8Slice(): Utf8Slice | undefined {
  if (!isUtf8SliceKnown) {
    knownUtf8Slice = lookUpUtf8Slice();
    isUtf8SliceKnown = true;
  }
  return knownUtf8Slice;
}

/**
 * Longest strings for which other code beats `utf8Slice`: the ASCII fast path up
 * to the first, and `TextDecoder` up to the second (measured 2026-12-31 on Node
 * 24, Deno 2.9.10 and Bun 1.4). Without `utf8Slice`, the ASCII fast path goes up
 * to `FROM_CHAR_CODE_THRESHOLD`, and `TextDecoder` has no limit.
 */
const MAX_ASCII_BYTES_BEFORE_UTF8_SLICE = 24;
const MAX_BYTES_BEFORE_UTF8_SLICE = 16;

/**
 * Longest strings to use `utf8Slice` for. In Deno 2.9.10 the time of `utf8Slice`
 * more than doubles from 256 to 257 bytes of ASCII, where `TextDecoder` becomes
 * faster, and at 64 KiB it takes 9 times as long. Node.js has no such limit, and
 * loses up to 30% for strings above it, less the longer they are.
 */
const MAX_UTF8_SLICE_BYTES = 256;

/**
 * Threshold for using fromCharCode ASCII fast-path vs TextDecoder.
 *
 * Originally tuned to 32 when the fast path paid a `subarray` allocation per
 * call (see packages/benchmarks/text_encoding_bench.ts). With the range-based
 * decode the fast path is allocation-free and the crossover moves out:
 * measured 2026-07-10 on Deno 2.9.2/arm64, range fromCharCode vs
 * subarray+TextDecoder was 64 vs 87 ns at 40 bytes, 83 vs 86 ns at 48 bytes,
 * and 107 vs 86 ns at 64 bytes.
 */
const FROM_CHAR_CODE_THRESHOLD = 48;

/**
 * Decodes a byte range of a Uint8Array into a string, using an ASCII
 * fast-path for small strings, and the runtime's `Buffer` for those of medium
 * length if it has one.
 *
 * Taking the range as (start, end) instead of a pre-sliced view lets hot read
 * paths decode directly out of their backing buffer without allocating a
 * `subarray` wrapper per string; the wrapper is only created for TextDecoder.
 *
 * - Short ASCII strings decode via String.fromCharCode: up to
 *   MAX_ASCII_BYTES_BEFORE_UTF8_SLICE bytes, or FROM_CHAR_CODE_THRESHOLD in a
 *   runtime without `utf8Slice`.
 * - Other strings of MAX_BYTES_BEFORE_UTF8_SLICE + 1 to MAX_UTF8_SLICE_BYTES
 *   bytes decode via `utf8Slice`, if the runtime has it.
 * - All others decode via TextDecoder.
 *
 * @param bytes The Uint8Array containing the encoded string.
 * @param start The inclusive start offset of the encoded string.
 * @param end The exclusive end offset of the encoded string.
 * @param findUtf8Slice Finds the native decoder. For tests of runtimes without.
 * @returns The decoded string.
 */
export function decodeUtf8Range(
  bytes: Uint8Array,
  start: number,
  end: number,
  findUtf8Slice: () => Utf8Slice | undefined = getUtf8Slice,
): string {
  // Clamp the range exactly like `bytes.subarray(start, end)` would. Without
  // this, a malformed length that points past the buffer reads
  // `bytes[i] === undefined`, which passes the ASCII check (`undefined > 127`
  // is false) and `String.fromCharCode(undefined)` fabricates NUL characters
  // instead of decoding only the available bytes.
  if (end > bytes.length) {
    end = bytes.length;
  }
  if (start < 0) {
    start = 0;
  }
  const len = end - start;
  if (len <= 0) {
    return "";
  }

  const utf8Slice =
    len > MAX_BYTES_BEFORE_UTF8_SLICE && len <= MAX_UTF8_SLICE_BYTES
      ? findUtf8Slice()
      : undefined;

  // For small strings, try the ASCII fast-path
  if (
    len <=
      (utf8Slice ? MAX_ASCII_BYTES_BEFORE_UTF8_SLICE : FROM_CHAR_CODE_THRESHOLD)
  ) {
    // Check if all bytes are ASCII (< 128)
    let isAscii = true;
    for (let i = start; i < end; i++) {
      if (bytes[i]! > 127) {
        isAscii = false;
        break;
      }
    }

    if (isAscii) {
      // Use String.fromCharCode for ASCII strings
      // Process in chunks of 8 for better performance
      let result = "";
      let i = start;
      const end8 = end - (len % 8);

      // Process 8 bytes at a time
      for (; i < end8; i += 8) {
        result += String.fromCharCode(
          bytes[i]!,
          bytes[i + 1]!,
          bytes[i + 2]!,
          bytes[i + 3]!,
          bytes[i + 4]!,
          bytes[i + 5]!,
          bytes[i + 6]!,
          bytes[i + 7]!,
        );
      }

      // Process the 0-7 remaining bytes with a single fromCharCode call.
      // A per-byte append here would allocate one rope string per byte, which
      // dominates GC pressure on record workloads full of short field names.
      switch (end - i) {
        case 1:
          result += String.fromCharCode(bytes[i]!);
          break;
        case 2:
          result += String.fromCharCode(bytes[i]!, bytes[i + 1]!);
          break;
        case 3:
          result += String.fromCharCode(
            bytes[i]!,
            bytes[i + 1]!,
            bytes[i + 2]!,
          );
          break;
        case 4:
          result += String.fromCharCode(
            bytes[i]!,
            bytes[i + 1]!,
            bytes[i + 2]!,
            bytes[i + 3]!,
          );
          break;
        case 5:
          result += String.fromCharCode(
            bytes[i]!,
            bytes[i + 1]!,
            bytes[i + 2]!,
            bytes[i + 3]!,
            bytes[i + 4]!,
          );
          break;
        case 6:
          result += String.fromCharCode(
            bytes[i]!,
            bytes[i + 1]!,
            bytes[i + 2]!,
            bytes[i + 3]!,
            bytes[i + 4]!,
            bytes[i + 5]!,
          );
          break;
        case 7:
          result += String.fromCharCode(
            bytes[i]!,
            bytes[i + 1]!,
            bytes[i + 2]!,
            bytes[i + 3]!,
            bytes[i + 4]!,
            bytes[i + 5]!,
            bytes[i + 6]!,
          );
          break;
      }

      return result;
    }
  }

  if (utf8Slice) {
    return utf8Slice.call(bytes, start, end);
  }

  // Fall back to TextDecoder for non-ASCII or large strings
  if (start === 0 && end === bytes.length) {
    return decoder.decode(bytes);
  }
  return decoder.decode(bytes.subarray(start, end));
}

/**
 * Decodes a Uint8Array into a string, using an ASCII fast-path for small strings.
 *
 * Convenience wrapper over {@link decodeUtf8Range} for callers that already
 * hold an exact-sized view.
 *
 * @param bytes The Uint8Array to decode.
 * @returns The decoded string.
 */
export function decodeWithFastPath(bytes: Uint8Array): string {
  return decodeUtf8Range(bytes, 0, bytes.length);
}
