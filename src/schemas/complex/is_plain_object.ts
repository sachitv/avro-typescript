/**
 * Tells whether `value` is an object that is not null or an array. Instances of
 * a class count too, such as a `Map` or a `Date`.
 */
export function isPlainObject(
  value: unknown,
): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
