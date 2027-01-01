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

/** Counts for items of one type that are read into another. */
function countResolved(reader: Type, writer: Type): number {
  return countResolvedEmptyValues(writer, reader.createResolver(writer));
}

describe("countResolvedEmptyValues", () => {
  const empty = createType(record("Row"));
  const nulls = createType(record("Row", "null", "null"));
  /** An empty record and a reader that adds one field to it. */
  const adding = (type: SchemaLike, value: unknown) =>
    createType({
      type: "record",
      name: "Row",
      fields: [{ name: "added", type, default: value }],
    } as SchemaLike);

  it("counts the fields that the reader adds", () => {
    assertEquals(countResolved(adding("null", null), empty), 2);
    assertEquals(countResolved(adding("string", "text"), empty), 2);
    // The bytes of a default are one value.
    assertEquals(countResolved(adding("bytes", "abc"), empty), 2);
  });

  it("counts what is inside the fields that the reader adds", () => {
    const inner = record("Inner", "null", "null");
    const value = { f0: null, f1: null };
    // The row, the field, and the two nulls in it.
    assertEquals(countResolved(adding(inner, value), empty), 4);
    const array = { type: "array", items: inner } as SchemaLike;
    assertEquals(countResolved(adding(array, [value, value]), empty), 8);
    const map = { type: "map", values: "int" } as SchemaLike;
    assertEquals(countResolved(adding(map, { a: 1, b: 2 }), empty), 4);
  });

  it("counts the fields that the reader drops", () => {
    assertEquals(countResolved(empty, nulls), 3);
  });

  it("counts a default that is too large for the arguments of a call", () => {
    const items = Array.from({ length: 200_000 }, (_, i) => i);
    const array = { type: "array", items: "int" } as SchemaLike;
    assertEquals(countResolved(adding(array, items), empty), 200_002);
    const map = { type: "map", values: "int" } as SchemaLike;
    const entries = Object.fromEntries(items.map((i) => [`k${i}`, i]));
    assertEquals(countResolved(adding(map, entries), empty), 200_002);
  });

  it("counts what a logical type of the reader makes", () => {
    class PairType extends WrappedType {
      protected override fromUnderlying(value: Record<string, unknown>) {
        return { first: value, second: null };
      }
    }
    // The pair, the record, and the two nulls in them.
    const pair = new PairType(adding("null", null));
    assertEquals(countResolved(pair, empty), 4);
  });

  it("counts a value that contains itself once", () => {
    const value: Record<string, unknown> = { nothing: null };
    value.self = value;
    class EndlessType extends WrappedType {
      protected override fromUnderlying() {
        return value;
      }
    }
    // The value, its null, and the value again.
    assertEquals(countResolved(new EndlessType(empty), empty), 3);
  });

  it("counts nothing when the writer's type takes up bytes", () => {
    const writer = createType(record("Row", "int"));
    assertEquals(countResolved(writer, writer), 0);
  });
});
