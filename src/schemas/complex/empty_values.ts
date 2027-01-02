import { LogicalType } from "../logical/logical_type.ts";
import { NullType } from "../primitive/null_type.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import type { Resolver } from "../resolver.ts";
import type { Type } from "../type.ts";
import { RecordType } from "./record_type.ts";

/**
 * Counts the values that reading a type makes out of no bytes at all: 1 for a
 * null, and for a record of only such fields, itself and all of its fields.
 *
 * @param type The type to look at.
 * @param known Counts of the records seen so far.
 * @returns The number of values, or 0 for a type that takes up bytes.
 */
export function countEmptyValues(
  type: Type,
  known: Map<Type, number> = new Map(),
): number {
  if (type instanceof NullType) {
    return 1;
  }
  if (type instanceof LogicalType) {
    return countEmptyValues(type.getUnderlyingType(), known);
  }
  if (!(type instanceof RecordType)) {
    return 0;
  }
  let count = known.get(type);
  if (count === undefined) {
    // For a record inside itself, which only ends where something takes bytes.
    known.set(type, 0);
    const fields = type.getFields().map((field) =>
      countEmptyValues(field.getType(), known)
    );
    count = fields.includes(0) ? 0 : fields.reduce((sum, n) => sum + n, 1);
    known.set(type, count);
  }
  return count;
}

/**
 * Like {@link countEmptyValues}, for data that is read into another type. Its
 * fields that the writer does not have are filled with their defaults, which
 * can be records or arrays with many values.
 *
 * Reads one item to count them, as items out of no bytes are all the same.
 *
 * @param writer The type the data was written with.
 * @param resolver Reads that data into the other type.
 * @returns The number of values, or 0 for a type that takes up bytes.
 */
export function countResolvedEmptyValues(
  writer: Type,
  resolver: Resolver,
): number {
  const count = countEmptyValues(writer);
  if (count === 0) {
    return 0;
  }
  const item = resolver.readSync(new SyncReadableTap(new ArrayBuffer(0)));
  return Math.max(count, countValues(item));
}

/** Counts a value, and all that are in it. */
function countValues(value: unknown): number {
  const values = new Set<object>();
  const open = [value];
  let count = 0;
  while (open.length > 0) {
    count++;
    const next = open.pop();
    // The set is for what a logical type makes, which could contain itself.
    if (typeof next === "object" && next !== null && !values.has(next)) {
      values.add(next);
      const parts = next instanceof Map
        ? next.values()
        : ArrayBuffer.isView(next)
        ? []
        : Object.values(next);
      // One by one, as a call cannot have as many arguments as a large default.
      for (const part of parts) {
        open.push(part);
      }
    }
  }
  return count;
}
