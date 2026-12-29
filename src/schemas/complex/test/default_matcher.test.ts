import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { DefaultMatcher } from "../default_matcher.ts";

const POINT: SchemaLike = {
  type: "record",
  name: "Point",
  fields: [{ name: "x", type: "int" }, { name: "y", type: "int", default: 0 }],
};
const LONGS: SchemaLike = { type: "map", values: "long" };
const DURATION: SchemaLike = {
  type: "fixed",
  name: "D",
  size: 12,
  logicalType: "duration",
};
const TIMESTAMP: SchemaLike = { type: "long", logicalType: "timestamp-millis" };
const TIME: SchemaLike = { type: "int", logicalType: "time-millis" };
const UUID: SchemaLike = { type: "string", logicalType: "uuid" };

function matches(schema: SchemaLike, value: unknown): boolean {
  return new DefaultMatcher().matches(createType(schema), value);
}

describe("DefaultMatcher", () => {
  const matching: [string, SchemaLike, unknown][] = [
    ["null", "null", null],
    ["a float", "float", 0.1],
    ["an array", { type: "array", items: "int" }, [1, 2]],
    ["a map", LONGS, { a: 1 }],
    ["an object without a prototype", LONGS, Object.create(null)],
    ["a long that is not exact in JSON", "long", 2 ** 60],
    ["a timestamp that is not exact in JSON", TIMESTAMP, 2 ** 60],
    ["a record", POINT, { x: 1, y: 2 }],
    ["a record without an optional field", POINT, { x: 1 }],
    ["one type of a union", ["null", "int"], 1],
    ["a timestamp as a number", TIMESTAMP, 5],
    ["a duration as a string", DURATION, "\0".repeat(12)],
    ["a string that is no UUID for a UUID", UUID, "a"],
    ["a number that is no time for a time", TIME, -630],
  ];
  for (const [name, schema, value] of matching) {
    it(`matches ${name}`, () => {
      assertEquals(matches(schema, value), true);
    });
  }

  const other: [string, SchemaLike, unknown][] = [
    ["a string for an int", "int", "1"],
    ["a number too large for a long", "long", 2 ** 64],
    ["a fraction for a long", "long", 1.5],
    ["null for a map", LONGS, null],
    ["a string for a float", "float", "1"],
    ["a number too large for a float", "float", 1e300],
    ["an array with another item", { type: "array", items: "int" }, [1, "a"]],
    ["an object for an array", { type: "array", items: "int" }, {}],
    ["a map with another value", LONGS, { a: "b" }],
    ["a Map for a map", LONGS, new Map()],
    ["a record without a required field", POINT, { y: 1 }],
    ["a record with an unknown field", POINT, { x: 1, z: 1 }],
    ["a record with another value", POINT, { x: "a" }],
    ["a string for a record", POINT, "a"],
    ["no type of a union", ["null", "int"], "a"],
    ["a Date for a timestamp", TIMESTAMP, new Date(5)],
    ["an object for a duration", DURATION, { months: 1, days: 2, millis: 3 }],
    ["a string of the wrong length for a duration", DURATION, "a"],
  ];
  for (const [name, schema, value] of other) {
    it(`does not match ${name}`, () => {
      assertEquals(matches(schema, value), false);
    });
  }
});
