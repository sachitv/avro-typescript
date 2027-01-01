import { assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { IntType } from "../../primitive/int_type.ts";
import { NullType } from "../../primitive/null_type.ts";
import { SafeLongType } from "../../primitive/safe_long_type.ts";
import {
  kindOfBranch,
  kindOfType,
  kindOfValue,
  type ValueKind,
} from "../value_kind.ts";

const logical = (type: unknown, logicalType: string, more = {}) =>
  ({ type, logicalType, ...more }) as SchemaLike;
const fixed = (size: number) => ({ type: "fixed", name: "F", size });

const KINDS: [schema: SchemaLike, kind: ValueKind][] = [
  ["null", "null"],
  ["boolean", "boolean"],
  ["int", "number"],
  ["long", "bigint"],
  ["float", "number"],
  ["double", "number"],
  ["string", "string"],
  ["bytes", "bytes"],
  [{ type: "enum", name: "E", symbols: ["A", "B"] }, "string"],
  [fixed(2) as SchemaLike, "bytes"],
  [{ type: "array", items: "int" }, "array"],
  [{ type: "map", values: "int" }, "map"],
  [
    { type: "record", name: "R", fields: [{ name: "a", type: "int" }] },
    "object",
  ],
  [logical("bytes", "decimal", { precision: 4 }), "bigint"],
  [logical({ ...fixed(4) }, "decimal", { precision: 4 }), "bigint"],
  [logical("string", "uuid"), "string"],
  [logical(fixed(16), "uuid"), "string"],
  [logical(fixed(12), "duration"), "object"],
  [logical("int", "date"), "number"],
  [logical("int", "time-millis"), "number"],
  [logical("long", "time-micros"), "bigint"],
  [logical("long", "timestamp-millis"), "date"],
  [logical("long", "timestamp-micros"), "bigint"],
  [logical("long", "timestamp-nanos"), "bigint"],
  [logical("long", "local-timestamp-millis"), "number"],
  [logical("long", "local-timestamp-micros"), "bigint"],
  [logical("long", "local-timestamp-nanos"), "bigint"],
];

describe("kindOfType", () => {
  it("is the kind of the values of the type", () => {
    for (const [schema, kind] of KINDS) {
      const type = createType(schema);
      const name = JSON.stringify(schema);
      assertStrictEquals(kindOfType(type), kind, name);
      assertStrictEquals(kindOfValue(type.random()), kind, name);
    }
  });

  it("is a number for a long that is read as one", () => {
    const type = new SafeLongType();
    assertStrictEquals(kindOfType(type), "number");
    assertStrictEquals(kindOfValue(type.random()), "number");
  });

  it("is not known for other classes, also those that extend a type", () => {
    class CustomInt extends IntType {}
    assertStrictEquals(kindOfType(new CustomInt()), undefined);
    assertStrictEquals(kindOfType(createType(["null", "int"])), undefined);
  });
});

describe("kindOfBranch", () => {
  it("is that of its type, unless it is the null branch", () => {
    class CustomNull extends NullType {}
    const branch = (isNull: boolean, type: NullType | IntType) =>
      kindOfBranch({ isNull, type });
    assertStrictEquals(branch(false, new IntType()), "number");
    assertStrictEquals(branch(true, new NullType()), "null");
    assertStrictEquals(branch(true, new CustomNull()), "null");
    assertStrictEquals(branch(false, new CustomNull()), undefined);
  });
});

describe("kindOfValue", () => {
  it("tells apart what JavaScript can", () => {
    const values: [unknown, string][] = [
      [null, "null"],
      [undefined, "undefined"],
      [true, "boolean"],
      [1, "number"],
      [1n, "bigint"],
      ["", "string"],
      [new Uint8Array(), "bytes"],
      [[], "array"],
      [new Map(), "map"],
      [new Date(), "date"],
      [{}, "object"],
      [Object.create(null), "object"],
      [() => {}, "other"],
      [Symbol(), "other"],
    ];
    for (const [value, kind] of values) {
      assertStrictEquals(kindOfValue(value), kind);
    }
  });
});
