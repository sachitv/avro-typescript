import { LogicalType } from "../logical/logical_type.ts";
import { NullType } from "../primitive/null_type.ts";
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
 * Like {@link countEmptyValues}, for data that is read into another type. A
 * reader's record can have more fields than the writer's, filled with defaults.
 * Only the items' own fields are looked at: ones added to a record deeper
 * inside, or to one in a union, are not counted.
 *
 * @param reader The type to read into.
 * @param writer The type the data was written with.
 */
export function countResolvedEmptyValues(reader: Type, writer: Type): number {
  if (reader instanceof LogicalType) {
    return countResolvedEmptyValues(reader.getUnderlyingType(), writer);
  }
  const count = countEmptyValues(writer);
  return count > 0 && reader instanceof RecordType
    ? Math.max(count, 1 + reader.getFields().length)
    : count;
}
