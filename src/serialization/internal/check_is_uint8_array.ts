import { isUint8Array } from "./is_uint8_array.ts";

/**
 * Refuses other typed arrays, whose length is not in bytes, and ArrayBuffers.
 * @param value What a caller gave, which may not be type-checked.
 * @param name What to call it in the error, at the start of the sentence.
 * @throws TypeError when `value` is not a `Uint8Array`.
 */
export function checkIsUint8Array(
  value: unknown,
  name: string,
): asserts value is Uint8Array {
  // The first test is only there because it is faster.
  if (
    (value as Uint8Array | undefined)?.constructor !== Uint8Array &&
    !isUint8Array(value)
  ) {
    throw new TypeError(`${name} must be a Uint8Array`);
  }
}
