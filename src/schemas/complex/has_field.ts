/**
 * Checks if a record value has a field, as its own property or an inherited one
 * such as a getter of its class. What every object inherits, like `toString`,
 * does not count: a field of that name has to be an own property.
 */
export function hasField(record: object, name: string): boolean {
  return Object.hasOwn(record, name) ||
    (name in record && !(name in Object.prototype));
}
