import { throwInvalidError } from "../error.ts";
import type { Type } from "../type.ts";

/**
 * Checks if a field that is not an own property of a record value comes from
 * its class or another prototype, like a getter. Object.prototype does not
 * count: every object has its `toString`, so a field of that name is missing.
 */
function isInheritedField(record: object, name: string): boolean {
  let owner = Object.getPrototypeOf(record);
  while (owner !== null && owner !== Object.prototype) {
    if (Object.hasOwn(owner, name)) {
      return true;
    }
    owner = Object.getPrototypeOf(owner);
  }
  return false;
}

/** Says why a field that is not an own property cannot be written. */
export function missingFieldReason(
  record: object,
  name: string,
  hasDefault: boolean,
): string {
  if (isInheritedField(record, name)) {
    return "the field is inherited; set it on the value itself";
  }
  return hasDefault
    ? "the field is missing; cloneFromValue() fills in its default"
    : "the field is missing";
}

/**
 * Refuses to write a record without one of its fields, with or without a
 * default. The specification: "The presence of a default value does not make
 * the field optional at encoding time."
 */
export function throwMissingField(
  record: object,
  name: string,
  hasDefault: boolean,
  recordType: Type,
): never {
  throwInvalidError(
    [name],
    undefined,
    recordType,
    missingFieldReason(record, name, hasDefault),
  );
}

/**
 * Refuses an inherited field where a missing one gets its default, as that
 * would silently replace the value that the object seems to have.
 */
export function refuseInheritedField(record: object, name: string): void {
  if (isInheritedField(record, name)) {
    throw new Error(
      `Record field ${name} is inherited. Set it on the value itself.`,
    );
  }
}
