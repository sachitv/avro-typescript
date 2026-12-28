import {
  assertEquals,
  assertInstanceOf,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { EnumType } from "../../schemas/complex/enum_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { DurationLogicalType } from "../../schemas/logical/duration_logical_type.ts";
import type { Type } from "../../schemas/type.ts";
import { createType, type SchemaLike } from "../create_type.ts";

const COLOR: SchemaLike = {
  type: "enum",
  name: "Color",
  symbols: ["RED", "BLUE"],
};

function record(name: string, fields: Record<string, SchemaLike>): SchemaLike {
  return {
    type: "record",
    name,
    fields: Object.entries(fields).map(([name, type]) => ({ name, type })),
  };
}

function roundTrip(type: Type, value: unknown): unknown {
  return type.fromSyncBuffer(type.toSyncBuffer(value as never));
}

describe("named types defined inside a record", () => {
  it("can be used by a later record", () => {
    // Building First looks up Size, which is inside Inner. That used to build
    // Second too, before First had got to Color, and left it without fields.
    const type = createType(record("Outer", {
      first: record("First", {
        inner: record("Inner", {
          size: { type: "enum", name: "Size", symbols: ["S"] },
        }),
        size: "Size",
        color: COLOR,
      }),
      second: record("Second", { color: "Color" }),
    }));
    const value = {
      first: { inner: { size: "S" }, size: "S", color: "RED" },
      second: { color: "BLUE" },
    };
    assertEquals(roundTrip(type, value), value);
  });

  it("can be used before the field that defines them", () => {
    const type = createType(record("Outer", {
      first: record("First", { color: "Color" }),
      second: COLOR,
    }));
    const value = { first: { color: "RED" }, second: "BLUE" };
    assertEquals(roundTrip(type, value), value);
  });

  const definitions: [string, SchemaLike][] = [
    ["a field", COLOR],
    ["an array", { type: "array", items: COLOR }],
    ["a map", { type: "map", values: COLOR }],
    ["a union", ["null", COLOR]],
    ["a type in a type", { type: COLOR }],
    ["a nested record", record("Inner", { color: COLOR })],
  ];
  for (const [place, schema] of definitions) {
    it(`are found in a shared registry when defined in ${place}`, () => {
      const registry = new Map<string, Type>();
      createType(record("Outer", { value: schema }), { registry });
      assertInstanceOf(createType("Color", { registry }), EnumType);
    });
  }

  it("are the same instance as in the field", () => {
    const registry = new Map<string, Type>();
    const type = createType(record("Outer", { color: COLOR }), { registry });
    assertInstanceOf(type, RecordType);
    assertStrictEquals(
      type.getField("color")!.getType(),
      createType("Color", { registry }),
    );
  });

  it("keep a logical type that is around them", () => {
    const registry = new Map<string, Type>();
    createType(
      record("Outer", {
        length: {
          type: { type: "fixed", name: "Length", size: 12 },
          logicalType: "duration",
        },
      }),
      { registry },
    );
    assertInstanceOf(createType("Length", { registry }), DurationLogicalType);
  });

  it("can share a definition object between namespaces", () => {
    const registry = new Map<string, Type>();
    createType([
      { ...record("One", { color: COLOR }) as object, namespace: "a" },
      { ...record("Two", { color: COLOR }) as object, namespace: "b" },
    ] as SchemaLike, { registry });
    for (const [outer, inner] of [["a.One", "a.Color"], ["b.Two", "b.Color"]]) {
      const type = registry.get(outer!);
      assertInstanceOf(type, RecordType);
      const color = type.getField("color")!.getType();
      assertInstanceOf(color, EnumType);
      assertEquals(color.getFullName(), inner);
    }
  });

  it("can be error types", () => {
    const registry = new Map<string, Type>();
    createType(
      record("Outer", {
        error: { type: "error", name: "Failure", fields: [] },
      }),
      { registry },
    );
    assertInstanceOf(createType("Failure", { registry }), RecordType);
  });

  it("cannot be defined twice", () => {
    assertThrows(
      () => createType(record("Outer", { one: COLOR, two: COLOR })),
      Error,
      "Duplicate Avro type name: Color",
    );
  });
});

describe("a shared registry", () => {
  it("finds types when another record in it is invalid", () => {
    const registry = new Map<string, Type>();
    createType(record("Invalid", { value: "Unknown" }), { registry });
    createType(record("Valid", { color: COLOR }), { registry });
    assertInstanceOf(createType("Color", { registry }), EnumType);
  });

  const added: [string, SchemaLike][] = [
    ["a record", record("Added", { value: "int" })],
    ["an enum", { type: "enum", name: "Added", symbols: ["A"] }],
    ["a fixed", { type: "fixed", name: "Added", size: 12 }],
    ["a logical type", {
      type: "fixed",
      name: "Added",
      size: 12,
      logicalType: "duration",
    }],
  ];
  for (const [kind, schema] of added) {
    it(`does not keep ${kind} when the rest of the schema fails`, () => {
      const registry = new Map<string, Type>();
      createType(COLOR, { registry });
      assertThrows(
        () => createType([schema, "Unknown"], { registry }),
        Error,
        "Undefined Avro type reference: Unknown",
      );
      assertEquals([...registry.keys()], ["Color"]);
    });
  }

  it("gets a replaced type back when a schema fails", () => {
    const registry = new Map<string, Type>();
    const length = createType(
      { type: "fixed", name: "Length", size: 12 },
      { registry },
    );
    // The logical type replaces Length, and then the second branch fails.
    assertThrows(
      () =>
        createType([{ type: "Length", logicalType: "duration" }, "Unknown"], {
          registry,
        }),
      Error,
      "Undefined Avro type reference: Unknown",
    );
    assertStrictEquals(registry.get("Length"), length);
  });

  it("does not get the types in a request before its first use", () => {
    // So a message whose response is invalid leaves none of them behind.
    const registry = new Map<string, Type>();
    createType({
      type: "request",
      name: "Message",
      fields: [{ name: "color", type: COLOR }],
    }, { registry });
    assertEquals([...registry.keys()], []);
  });
});
