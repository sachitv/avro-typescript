import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";

/*
 * The Avro specification, on the default of a record field: "Default values for
 * union fields correspond to the first schema that matches in the union." The
 * value is given as it is, without the name of its branch.
 */

function field(type: SchemaLike, defaultValue: unknown): RecordType {
  return createType({
    type: "record",
    name: "R",
    fields: [{ name: "f", type, default: defaultValue }],
  }) as RecordType;
}

function getDefault(type: SchemaLike, defaultValue: unknown): unknown {
  return field(type, defaultValue).getField("f")!.getDefault();
}

function writeDefault(type: SchemaLike, defaultValue: unknown): unknown {
  const json = field(type, defaultValue).toJSON() as {
    fields: { default: unknown }[];
  };
  return json.fields[0].default;
}

const POINT: SchemaLike = {
  type: "record",
  name: "Point",
  fields: [{ name: "x", type: "int", default: 1 }],
};
const MAP: SchemaLike = { type: "map", values: "string" };

describe("a default of a union field", () => {
  const matching: [string, SchemaLike, unknown, unknown][] = [
    ["the first type", ["string", "null"], "abc", { string: "abc" }],
    ["a later type", ["null", "string"], "abc", { string: "abc" }],
    ["null", ["null", "string"], null, null],
    ["null as a later type", ["string", "null"], null, null],
    ["the first of two that match", ["int", "long"], 5, { int: 5 }],
    ["a long too big for an int", ["int", "long"], 2 ** 40, {
      long: 2n ** 40n,
    }],
    ["a double that is no long", ["long", "double"], 1.5, { double: 1.5 }],
    ["a double too large for a float", ["float", "double"], 1e300, {
      double: 1e300,
    }],
    ["a string that is no bytes", ["bytes", "string"], "\u0100", {
      string: "\u0100",
    }],
    [
      "a string that is no fixed",
      [{ type: "fixed", name: "F", size: 1 }, "string"],
      "\u0100",
      { string: "\u0100" },
    ],
    ["an array", ["null", { type: "array", items: "int" }], [1], {
      array: [1],
    }],
    ["a map", ["null", MAP], { a: "b" }, { map: new Map([["a", "b"]]) }],
    ["a record", ["null", POINT], { x: 2 }, { Point: { x: 2 } }],
    ["a record without its optional fields", ["null", POINT], {}, {
      Point: { x: 1 },
    }],
  ];
  for (const [name, type, value, expected] of matching) {
    it(`can be ${name}`, () => {
      assertEquals(getDefault(type, value), expected);
    });
  }

  it("can be inside the default of another type", () => {
    const type = { type: "array", items: ["null", "string"] };
    assertEquals(getDefault(type, [null, "a"]), [null, { string: "a" }]);
  });

  it("is refused when it is a Map and only a record takes objects", () => {
    assertThrows(() => getDefault([POINT, "null"], new Map([["a", 1]])));
  });

  for (
    const json of [
      "1152921504606846976",
      "9223372036854775807",
      "-9223372036854775808",
    ]
  ) {
    it(`is refused when it is the long ${json}, not exact in JSON`, () => {
      assertThrows(
        () => getDefault(["long", "double"], JSON.parse(json)),
        Error,
        "is not a safe integer JSON number",
      );
    });
  }

  it("is refused when no type matches", () => {
    assertThrows(() => getDefault(["int", "null"], "abc"), Error, "'abc'");
  });

  it("is found quickly in unions in unions", () => {
    // Trying each type anew at every level would take 2 ** 40 steps.
    const node = (name: string, other: string, z: SchemaLike): SchemaLike => ({
      type: "record",
      name,
      fields: [
        { name: "n", type: ["null", "A", other] },
        { name: "z", type: z },
      ],
    });
    const registry = new Map();
    const type = createType([
      {
        ...node("A", "B", "string") as object,
        fields: [
          { name: "n", type: ["null", "A", node("B", "B", "int")] },
          { name: "z", type: "string" },
        ],
      },
      "null",
    ] as SchemaLike, { registry });
    let value: unknown = null;
    for (let i = 0; i < 40; i++) {
      value = { n: value, z: true };
    }
    assertEquals(type.defaultFromJSON(value), value);
  });
});

describe("a default wrapped in the name of its type", () => {
  // Written by earlier versions of this library, so files contain it.
  it("is accepted", () => {
    assertEquals(getDefault(["string", "null"], { string: "abc" }), {
      string: "abc",
    });
  });

  it("is accepted for a record that has only optional fields", () => {
    assertEquals(getDefault([POINT, "null"], { Point: { x: 5 } }), {
      Point: { x: 5 },
    });
  });

  // Read as they are, these would give records that ignore the unknown fields.
  it("is accepted for a map of records with only optional fields", () => {
    const type = [{ type: "map", values: POINT }, "null"] as SchemaLike;
    assertEquals(getDefault(type, { map: { k: { x: 5 } } }), {
      map: new Map([["k", { x: 5 }]]),
    });
  });

  it("is accepted for a record in a record", () => {
    const outer: SchemaLike = {
      type: "record",
      name: "Outer",
      fields: [{ name: "Outer", type: POINT, default: {} }],
    };
    assertEquals(
      getDefault([outer, "null"], { Outer: { Outer: { x: 5 } } }),
      { Outer: { Outer: { x: 5 } } },
    );
  });

  it("is accepted for an array of records", () => {
    const type = [{ type: "array", items: POINT }, "null"] as SchemaLike;
    assertEquals(getDefault(type, { array: [{ x: 5 }] }), {
      array: [{ x: 5 }],
    });
  });

  it("is accepted with a value given in code", () => {
    const type = [POINT, { type: "long", logicalType: "timestamp-millis" }];
    const value = { long: new Date(5) };
    assertEquals(getDefault(type as SchemaLike, value), value);
  });

  it("is an ordinary value for a map that matches it", () => {
    assertEquals(getDefault([MAP, "string"], { string: "abc" }), {
      map: new Map([["string", "abc"]]),
    });
  });
});

describe("a default that contains the record it is part of", () => {
  const map: SchemaLike = { type: "map", values: "int" };

  it("knows the fields that come later", () => {
    const type = createType({
      type: "record",
      name: "A",
      fields: [
        { name: "u", type: ["null", "A", map], default: { u: null, z: 5 } },
        { name: "z", type: "int" },
      ],
    }) as RecordType;
    assertEquals(type.getField("u")!.getDefault(), { A: { u: null, z: 5 } });
  });

  it("keeps all values when another default needs the record first", () => {
    const inner = {
      type: "record",
      name: "B",
      fields: [{ name: "back", type: ["A", "null"], default: { A: { z: 5 } } }],
    };
    const registry = new Map();
    createType({
      type: "record",
      name: "A",
      fields: [
        { name: "x", type: ["null", inner], default: null },
        { name: "u", type: ["B", map], default: { map: { k: 1 } } },
        { name: "z", type: "int", default: 0 },
      ],
    }, { registry });
    const back = (registry.get("B") as RecordType).getField("back")!;
    assertEquals(back.getDefault(), {
      A: { x: null, u: { map: new Map([["k", 1]]) }, z: 5 },
    });
  });
});

describe("writing the default of a union field", () => {
  it("leaves out the name of the type", () => {
    assertEquals(writeDefault(["string", "null"], "abc"), "abc");
  });

  it("changes a wrapped default to that form", () => {
    assertEquals(writeDefault(["string", "null"], { string: "abc" }), "abc");
  });

  it("keeps null", () => {
    assertEquals(writeDefault(["null", "string"], null), null);
  });

  it("refuses a record that with all its fields matches an earlier one", () => {
    const record = (name: string, field: object): SchemaLike => ({
      type: "record",
      name,
      fields: [{ name: "a", type: "int" }, {
        name: "b",
        type: "int",
        ...field,
      }],
    });
    const type = [record("R1", {}), record("R2", { default: 0 })];
    assertEquals(getDefault(type, { a: 1 }), { R2: { a: 1, b: 0 } });
    assertThrows(
      () => writeDefault(type, { a: 1 }),
      Error,
      "Cannot write a union default of type R2",
    );
  });

  it("refuses a default that would be read as another type", () => {
    assertThrows(
      () => writeDefault(["bytes", "string"], { string: "abc" }),
      Error,
      "Cannot write a union default of type string",
    );
  });
});
