import { assertEquals, assertInstanceOf } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import { FixedType } from "../../schemas/complex/fixed_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { UnionType } from "../../schemas/complex/union_type.ts";
import { DecimalLogicalType } from "../../schemas/logical/decimal_logical_type.ts";
import type { Type } from "../../schemas/type.ts";

const FIXED: SchemaLike = { type: "fixed", name: "F", size: 2 };
const DECIMAL_OF_F: SchemaLike = {
  type: "F",
  logicalType: "decimal",
  precision: 4,
};

/** Plain uses F as it is, Money uses it as a decimal. */
function createUnion(): UnionType {
  const union = createType([
    FIXED,
    { type: "record", name: "Plain", fields: [{ name: "x", type: "F" }] },
    {
      type: "record",
      name: "Money",
      fields: [{ name: "d", type: DECIMAL_OF_F }],
    },
  ]);
  assertInstanceOf(union, UnionType);
  return union;
}

function fieldType(union: UnionType, branch: number, field: string): Type {
  const record = union.getTypes()[branch];
  assertInstanceOf(record, RecordType);
  return record.getField(field)!.getType();
}

describe("a logical type on the name of a fixed", () => {
  it("applies where it is written", () => {
    assertInstanceOf(fieldType(createUnion(), 2, "d"), DecimalLogicalType);
  });

  it("leaves other uses of the name alone, whichever is used first", () => {
    const union = createUnion();
    fieldType(union, 2, "d");
    assertInstanceOf(fieldType(union, 1, "x"), FixedType);
  });

  it("leaves a shared registry alone", () => {
    const registry = new Map<string, Type>();
    const fixed = createType(FIXED, { registry });
    createType(DECIMAL_OF_F, { registry });
    assertEquals(registry.get("F"), fixed);
  });

  it("leaves a shared registry alone when the name is wrapped", () => {
    const registry = new Map<string, Type>();
    const fixed = createType(FIXED, { registry });
    createType(
      { type: { type: "F" }, logicalType: "decimal", precision: 4 },
      { registry },
    );
    assertEquals(registry.get("F"), fixed);
  });
});

describe("a logical type on the definition of a fixed", () => {
  it("belongs to the name", () => {
    const registry = new Map<string, Type>();
    createType(
      { ...FIXED, logicalType: "decimal", precision: 4 } as SchemaLike,
      {
        registry,
      },
    );
    assertInstanceOf(createType("F", { registry }), DecimalLogicalType);
  });

  it("belongs to the name when it is around the definition", () => {
    const registry = new Map<string, Type>();
    createType(
      { type: FIXED, logicalType: "decimal", precision: 4 } as SchemaLike,
      { registry },
    );
    assertInstanceOf(createType("F", { registry }), DecimalLogicalType);
  });

  it("belongs to the name when it is around a type instance", () => {
    const registry = new Map<string, Type>();
    createType(
      { type: createType(FIXED), logicalType: "decimal", precision: 4 },
      { registry },
    );
    assertInstanceOf(createType("F", { registry }), DecimalLogicalType);
  });
});
