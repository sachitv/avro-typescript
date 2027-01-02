import { LogicalType } from "../logical/logical_type.ts";
import { BooleanType } from "../primitive/boolean_type.ts";
import { DoubleType } from "../primitive/double_type.ts";
import { FixedSizeBaseType } from "../primitive/fixed_size_base_type.ts";
import { FloatType } from "../primitive/float_type.ts";
import { NullType } from "../primitive/null_type.ts";
import type { Type } from "../type.ts";
import { FixedType } from "./fixed_type.ts";
import { RecordType } from "./record_type.ts";

const FIXED_SIZE_TYPES = [
  NullType,
  BooleanType,
  FloatType,
  DoubleType,
  FixedSizeBaseType,
];

/**
 * Returns how many bytes every value of a type takes, or `undefined` if that
 * depends on the value. In that case each value has at least one byte to read,
 * unless it is a type of a user that skips in its own way.
 *
 * With it a run of values can be skipped in one step. That matters for a count
 * from corrupt data: moving past a boolean does not read it, so a tap does not
 * have to notice the end of the data, and nulls have no bytes at all.
 *
 * @param type The type.
 * @param known The sizes of the records so far. Only used by this function.
 */
export function getFixedByteSize(
  type: Type,
  known: Map<Type, number | undefined> = new Map(),
): number | undefined {
  if (type instanceof LogicalType) {
    return skipsLike(type, LogicalType)
      ? getFixedByteSize(type.getUnderlyingType(), known)
      : undefined;
  }
  if (type instanceof RecordType) {
    if (!known.has(type)) {
      // For a record inside itself, which has no size.
      known.set(type, undefined);
      known.set(type, getRecordByteSize(type, known));
    }
    return known.get(type);
  }
  if (type instanceof FixedType) {
    return skipsLike(type, FixedType) ? type.getSize() : undefined;
  }
  return type instanceof FixedSizeBaseType &&
      FIXED_SIZE_TYPES.some((base) => skipsLike(type, base))
    ? type.sizeBytes()
    : undefined;
}

function getRecordByteSize(
  type: RecordType,
  known: Map<Type, number | undefined>,
): number | undefined {
  if (!skipsLike(type, RecordType)) {
    return undefined;
  }
  let size = 0;
  for (const field of type.getFields()) {
    const fieldSize = getFixedByteSize(field.getType(), known);
    if (fieldSize === undefined) {
      return undefined;
    }
    size += fieldSize;
  }
  return size;
}

/** Whether a type has the skip methods of a class. A subclass can have others. */
function skipsLike(
  type: Type,
  { prototype }: { prototype: Pick<Type, "skip" | "skipSync"> },
): boolean {
  return type.skip === prototype.skip && type.skipSync === prototype.skipSync;
}
