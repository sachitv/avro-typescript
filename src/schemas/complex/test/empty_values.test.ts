import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { LogicalType } from "../../logical/logical_type.ts";
import type { Type } from "../../type.ts";
import { NullType } from "../../primitive/null_type.ts";
import { countEmptyValues, countResolvedEmptyValues } from "../empty_values.ts";

/** A logical type that is stored as a null, and so takes no bytes. */
class NothingType extends LogicalType<string, null> {
  constructor() {
    super(new NullType());
  }
  protected override isInstance(value: unknown): value is string {
    return value === "nothing";
  }
  protected override toUnderlying(): null {
    return null;
  }
  protected override fromUnderlying(): string {
    return "nothing";
  }
  public override toJSON() {
    return "null";
  }
}

function count(schema: SchemaLike): number {
  return countEmptyValues(createType(schema));
}

function record(name: string, ...types: SchemaLike[]): SchemaLike {
  return {
    type: "record",
    name,
    fields: types.map((type, i) => ({ name: `f${i}`, type })),
  };
}

/** A logical type that is stored as a record. */
class WrappedType extends LogicalType<unknown, Record<string, unknown>> {
  constructor(record: Type) {
    super(record as Type<Record<string, unknown>>);
  }
  protected override isInstance(value: unknown): value is unknown {
    return value !== undefined;
  }
  protected override toUnderlying(value: unknown) {
    return value as Record<string, unknown>;
  }
  protected override fromUnderlying(value: Record<string, unknown>) {
    return value;
  }
  public override toJSON() {
    return "wrapped";
  }
}

describe("countEmptyValues", () => {
  it("counts a null as one", () => {
    assertEquals(count("null"), 1);
  });

  it("counts a logical type as what it is stored as", () => {
    assertEquals(countEmptyValues(new NothingType()), 1);
  });

  it("counts a record and its fields", () => {
    assertEquals(count(record("Nulls", "null", "null")), 3);
  });

  it("counts the fields of records inside a record", () => {
    // Outer, its null, Inner, and the two nulls in that.
    const inner = record("Inner", "null", "null");
    assertEquals(count(record("Outer", "null", inner)), 5);
  });

  it("counts a record again each time it is used", () => {
    assertEquals(count(record("Outer", record("Inner", "null"), "Inner")), 5);
  });

  it("counts nothing for a type that takes up bytes", () => {
    assertEquals(count("int"), 0);
  });

  it("counts nothing for a record with a field that takes up bytes", () => {
    assertEquals(count(record("Mixed", "null", "int")), 0);
  });

  it("counts nothing for a record that directly contains itself", () => {
    // No data can hold one, but looking at the schema has to end.
    assertEquals(count(record("Endless", "null", "Endless")), 0);
  });
});

describe("countResolvedEmptyValues", () => {
  const empty = createType(record("Row"));
  const nulls = createType(record("Row", "null", "null"));

  it("counts the fields that the reader adds", () => {
    assertEquals(countResolvedEmptyValues(nulls, empty), 3);
  });

  it("counts the fields that the reader drops", () => {
    assertEquals(countResolvedEmptyValues(empty, nulls), 3);
  });

  it("counts the fields that a logical type of the reader adds", () => {
    assertEquals(countResolvedEmptyValues(new WrappedType(nulls), empty), 3);
  });

  it("counts nothing when the writer's type takes up bytes", () => {
    const writer = createType(record("Row", "int"));
    assertEquals(countResolvedEmptyValues(nulls, writer), 0);
  });
});
