/**
 * Writes schema JSON as text, like `JSON.stringify`, but keeps the sign of -0:
 * `JSON.stringify` writes it as `0`, and in a `float` or `double` default those
 * are different IEEE 754 values. It is written as `-0.0`, as a parser may read
 * `-0` as the integer 0. That goes for every -0, also in an attribute that a
 * custom type adds.
 *
 * It takes plain JSON values: objects, arrays, strings, numbers, booleans and
 * null. Boxed numbers and strings are not supported, nor a `toJSON` method
 * that uses its key argument.
 *
 * As in `JSON.stringify`, an `undefined` property is left out, and an
 * `undefined` item or a hole in an array is written as `null`.
 */
export function schemaText(value: unknown): string {
  if (Object.is(value, -0)) {
    return "-0.0";
  }
  if (Array.isArray(value)) {
    // Unlike map(), this also visits the holes of a sparse array.
    const items = Array.from(value, (item) => schemaText(item) ?? "null");
    return `[${items.join(",")}]`;
  }
  if (typeof value === "object" && value !== null) {
    if ("toJSON" in value && typeof value.toJSON === "function") {
      return schemaText(value.toJSON());
    }
    const members: string[] = [];
    for (const [key, member] of Object.entries(value)) {
      const text = schemaText(member);
      if (text !== undefined) {
        members.push(`${JSON.stringify(key)}:${text}`);
      }
    }
    return `{${members.join(",")}}`;
  }
  return JSON.stringify(value);
}
