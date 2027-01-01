import { LogicalType } from "../logical/logical_type.ts";
import type { Type } from "../type.ts";
import { NamedType } from "../complex/named_type.ts";

/**
 * Returns the type that has a name, which can be inside a logical type.
 * @param type The type to look at.
 * @returns The record, enum or fixed, or undefined if the type has no name.
 * @internal
 */
export function getNamedType(type: Type): NamedType | undefined {
  const underlying = type instanceof LogicalType
    ? type.getUnderlyingType()
    : type;
  return underlying instanceof NamedType ? underlying : undefined;
}
