import { FloatType } from "../primitive/float_type.ts";
import { LongType } from "../primitive/long_type.ts";
import { LogicalType } from "../logical/logical_type.ts";
import type { Type } from "../type.ts";
import { ArrayType } from "./array_type.ts";
import { MapType } from "./map_type.ts";
import { RecordType } from "./record_type.ts";
import { isWriterUnion } from "./writer_union_resolver.ts";

/**
 * Checks which types a field default in schema JSON matches, to find "the first
 * schema that matches in the union".
 *
 * Only the JSON form of the specification matches, and records match only if
 * the default has no unknown fields. Results for arrays, maps and records are
 * kept, as unions in unions can ask for the same ones very often.
 */
export class DefaultMatcher {
  readonly #results = new Map<Type, Map<object, boolean>>();

  /**
   * Checks if a default matches a type.
   * @param type The type to match.
   * @param value The default as given in schema JSON.
   */
  public matches(type: Type, value: unknown): boolean {
    if (typeof value !== "object" || value === null) {
      return this.#matchesType(type, value);
    }
    let results = this.#results.get(type);
    if (!results) {
      results = new Map();
      this.#results.set(type, results);
    }
    let result = results.get(value);
    if (result === undefined) {
      result = this.#matchesType(type, value);
      results.set(value, result);
    }
    return result;
  }

  #matchesType(type: Type, value: unknown): boolean {
    if (isWriterUnion(type)) {
      return type.getTypes().some((branch) => this.matches(branch, value));
    }
    if (type instanceof ArrayType) {
      return Array.isArray(value) &&
        value.every((item) => this.matches(type.getItemsType(), item));
    }
    if (type instanceof MapType) {
      return isJSONObject(value) &&
        Object.values(value).every((entry) =>
          this.matches(type.getValuesType(), entry)
        );
    }
    if (type instanceof RecordType) {
      return isJSONObject(value) && this.#matchesRecord(type, value);
    }
    if (type instanceof LogicalType) {
      // The logical type has no part in the choice. If it cannot hold the value,
      // the default is an error, and not a value of a later type.
      return this.matches(type.getUnderlyingType(), value);
    }
    if (type instanceof LongType) {
      // Also if it is too large to be exact in JSON. The type then refuses it,
      // while going on would make it a float or a double. JSON.parse rounds the
      // largest long to 2 ** 63.
      return Number.isInteger(value) && Math.abs(value as number) <= 2 ** 63;
    }
    if (type instanceof FloatType) {
      return typeof value === "number" && Number.isFinite(Math.fround(value));
    }
    return canRead(type, value);
  }

  #matchesRecord(type: RecordType, value: Record<string, unknown>): boolean {
    return Object.keys(value).every((name) => type.getField(name)) &&
      type.getFields().every((field) => {
        const name = field.getName();
        return Object.hasOwn(value, name)
          ? this.matches(field.getType(), value[name])
          : field.hasDefault();
      });
  }
}

/** Checks for an object as JSON has it, so not a `Map` or a `Date`. */
function isJSONObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

/** Checks if a type that contains no other types can read a default. */
function canRead(type: Type, value: unknown): boolean {
  if (typeof value === "object" && value !== null) {
    // Never the JSON form of such a type. Trying it would put all of the value
    // in an error message, which is slow for a large one.
    return false;
  }
  try {
    type.cloneFromValue(type.defaultFromJSON(value));
    return true;
  } catch {
    return false;
  }
}
