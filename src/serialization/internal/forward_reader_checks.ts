import { isUint8Array } from "./is_uint8_array.ts";

/** Throws unless `count` is a non-negative integer number of bytes. */
export function assertByteCount(method: string, count: number): void {
  if (!Number.isInteger(count) || count < 0) {
    throw new RangeError(
      `${method}(${count}): expected a non-negative integer byte count`,
    );
  }
}

/** Throws unless a source returned bytes, which untyped sources may not. */
export function assertChunk(chunk: unknown): void {
  if (!isUint8Array(chunk)) {
    throw new TypeError(
      `Expected Uint8Array chunks, got ${
        Object.prototype.toString.call(chunk)
      }`,
    );
  }
}
