/**
 * Tells whether `value` is a `Uint8Array`, for input that may not be
 * type-checked. Unlike `instanceof`, this also accepts arrays from another
 * realm, such as an iframe or a test runner's sandbox.
 */
export function isUint8Array(value: unknown): value is Uint8Array {
  return Object.prototype.toString.call(value) === "[object Uint8Array]";
}
