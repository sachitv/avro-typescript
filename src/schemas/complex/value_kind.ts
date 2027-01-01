import { DecimalLogicalType } from "../logical/decimal_logical_type.ts";
import { DurationLogicalType } from "../logical/duration_logical_type.ts";
import {
  DateLogicalType,
  LocalTimestampMicrosLogicalType,
  LocalTimestampMillisLogicalType,
  LocalTimestampNanosLogicalType,
  TimeMicrosLogicalType,
  TimeMillisLogicalType,
  TimestampMicrosLogicalType,
  TimestampMillisLogicalType,
  TimestampNanosLogicalType,
} from "../logical/temporal_logical_types.ts";
import { UuidLogicalType } from "../logical/uuid_logical_type.ts";
import { BooleanType } from "../primitive/boolean_type.ts";
import { BytesType } from "../primitive/bytes_type.ts";
import { DoubleType } from "../primitive/double_type.ts";
import { FloatType } from "../primitive/float_type.ts";
import { IntType } from "../primitive/int_type.ts";
import { LongType } from "../primitive/long_type.ts";
import { SafeLongType } from "../primitive/safe_long_type.ts";
import { NullType } from "../primitive/null_type.ts";
import { StringType } from "../primitive/string_type.ts";
import type { Type } from "../type.ts";
import { ArrayType } from "./array_type.ts";
import { EnumType } from "./enum_type.ts";
import { FixedType } from "./fixed_type.ts";
import { MapType } from "./map_type.ts";
import { RecordType } from "./record_type.ts";

/** What JavaScript can tell about a value without looking inside it. */
export type ValueKind =
  | "null"
  | "undefined"
  | "boolean"
  | "number"
  | "bigint"
  | "string"
  | "bytes"
  | "array"
  | "map"
  | "date"
  | "object"
  | "other";

let kinds: Map<unknown, ValueKind> | undefined;

/** Made when first used, as the modules of these types can depend on this one. */
function getKinds(): Map<unknown, ValueKind> {
  return kinds ??= new Map<unknown, ValueKind>([
    [NullType, "null"],
    [BooleanType, "boolean"],
    [IntType, "number"],
    [LongType, "bigint"],
    [SafeLongType, "number"],
    [FloatType, "number"],
    [DoubleType, "number"],
    [StringType, "string"],
    [BytesType, "bytes"],
    [EnumType, "string"],
    [FixedType, "bytes"],
    [ArrayType, "array"],
    [MapType, "map"],
    [RecordType, "object"],
    [DecimalLogicalType, "bigint"],
    [UuidLogicalType, "string"],
    [DurationLogicalType, "object"],
    [DateLogicalType, "number"],
    [TimeMillisLogicalType, "number"],
    [TimeMicrosLogicalType, "bigint"],
    [TimestampMillisLogicalType, "date"],
    [TimestampMicrosLogicalType, "bigint"],
    [TimestampNanosLogicalType, "bigint"],
    [LocalTimestampMillisLogicalType, "number"],
    [LocalTimestampMicrosLogicalType, "bigint"],
    [LocalTimestampNanosLogicalType, "bigint"],
  ]);
}

/**
 * Returns the kind of all values of a type, or undefined for a class that this
 * library does not define, whose values can be anything.
 */
export function kindOfType(type: Type): ValueKind | undefined {
  return getKinds().get(type.constructor);
}

/**
 * Returns the kind of the values of a union's branch. A branch that is named
 * `null` only has that value, also if its type is a class of the caller's own.
 */
export function kindOfBranch(
  { isNull, type }: { isNull: boolean; type: Type },
): ValueKind | undefined {
  return isNull ? "null" : kindOfType(type);
}

/** Returns the kind of a value. */
export function kindOfValue(value: unknown): ValueKind {
  const type = typeof value;
  if (type !== "object") {
    return type === "function" || type === "symbol" ? "other" : type;
  }
  if (value === null) {
    return "null";
  }
  if (Array.isArray(value)) {
    return "array";
  }
  if (value instanceof Uint8Array) {
    return "bytes";
  }
  if (value instanceof Map) {
    return "map";
  }
  return value instanceof Date ? "date" : "object";
}
