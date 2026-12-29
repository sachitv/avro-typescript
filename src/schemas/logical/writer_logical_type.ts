import type { Type } from "../type.ts";

/** A logical type, as far as reading its data as another type needs it. */
export interface WriterLogicalType extends Type {
  /** Returns the type that the values are written as. */
  getUnderlyingType(): Type;
}

/**
 * Checks if a type is a logical type without importing it, as logical types
 * depend on the modules that use this.
 */
export function isWriterLogicalType(type: Type): type is WriterLogicalType {
  return "__AVRO_LOGICAL_TYPE__" in type.constructor;
}
