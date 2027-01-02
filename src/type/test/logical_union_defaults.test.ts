import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";

/*
 * The Avro specification, on the default of a record field: "Default values for
 * union fields correspond to the first schema that matches in the union." And
 * on logical types: "A logical type is always serialized using its underlying
 * Avro type".
 *
 * The specification does not say if the logical type counts when matching. It
 * does not here, nor in the Java and C++ libraries: the underlying type
 * matches. If the logical type cannot hold the value, that is an error.
 */
const TIME_MILLIS: SchemaLike = { type: "int", logicalType: "time-millis" };
const TIME_MICROS: SchemaLike = { type: "long", logicalType: "time-micros" };
const TIMESTAMP: SchemaLike = { type: "long", logicalType: "timestamp-millis" };
const UUID: SchemaLike = { type: "string", logicalType: "uuid" };
const DECIMAL: SchemaLike = {
  type: "bytes",
  logicalType: "decimal",
  precision: 2,
};

function createRecord(type: SchemaLike, defaultValue: unknown): RecordType {
  return createType({
    type: "record",
    name: "R",
    fields: [{ name: "f", type, default: defaultValue }],
  }) as RecordType;
}

function getDefault(type: SchemaLike, defaultValue: unknown): unknown {
  return createRecord(type, defaultValue).getField("f")!.getDefault();
}

describe("a union default for a logical type", () => {
  const accepted: [string, SchemaLike, unknown, unknown][] = [
    ["the first time", [TIME_MILLIS, "long"], 0, { int: 0 }],
    ["the last time", [TIME_MILLIS, "long"], 86399999, { int: 86399999 }],
    ["the last time in microseconds", [TIME_MICROS, "double"], 86399999999, {
      long: 86399999999n,
    }],
    ["a timestamp", [TIMESTAMP, "double"], 5, { long: new Date(5) }],
    ["a decimal", [DECIMAL, "string"], "\u0005", { bytes: 5n }],
  ];
  for (const [name, type, value, expected] of accepted) {
    it(`can be ${name}`, () => {
      assertEquals(getDefault(type, value), expected);
    });

    it(`is the same after toJSON() for ${name}`, () => {
      const json = createRecord(type, value).toJSON() as SchemaLike;
      const again = createType(json) as RecordType;
      assertEquals(again.getField("f")!.getDefault(), expected);
    });
  }

  const refused: [string, SchemaLike, unknown, string?][] = [
    ["a time before midnight", [TIME_MILLIS, "long"], -630],
    ["a time at the end of the day", [TIME_MILLIS, "long"], 86400000],
    ["a time in microseconds before midnight", [TIME_MICROS, "double"], -1],
    [
      "a time in microseconds at the end of the day",
      [TIME_MICROS, "double"],
      86400000000,
    ],
    [
      "a timestamp that Date cannot hold",
      [TIMESTAMP, "double"],
      8.64e15 + 1,
      "is outside the range of a Date",
    ],
    ["a string that is no UUID", [UUID, "bytes"], "abc"],
    ["a decimal with too many digits", [DECIMAL, "string"], "\u0001\u0000"],
  ];
  for (const [name, type, value, message = "Invalid value"] of refused) {
    it(`cannot be ${name}`, () => {
      assertThrows(() => getDefault(type, value), Error, message);
    });
  }

  it("goes to a later type when the underlying type does not match", () => {
    assertEquals(getDefault([TIME_MILLIS, "long"], 2 ** 40), {
      long: 2n ** 40n,
    });
  });

  const inOtherTypes: [string, SchemaLike, unknown][] = [
    [
      "a record",
      {
        type: "record",
        name: "Inner",
        fields: [{ name: "id", type: [UUID, "bytes"] }],
      },
      { id: "abc" },
    ],
    ["an array", { type: "array", items: [UUID, "bytes"] }, ["abc"]],
    ["a map", { type: "map", values: [UUID, "bytes"] }, { a: "abc" }],
  ];
  for (const [name, type, value] of inOtherTypes) {
    it(`is refused in the default of ${name}`, () => {
      assertThrows(() => getDefault(type, value), Error, "Invalid value");
    });
  }
});
