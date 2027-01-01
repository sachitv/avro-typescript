import { Buffer } from "node:buffer";
import { assertEquals, assertStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../../type/create_type.ts";

const record = (name: string, fields: unknown[]) =>
  ({ type: "record", name, fields }) as SchemaLike;
const date = { type: "int", logicalType: "date" } as const;
const OLD = record("User", [
  { name: "id", type: "int" },
  { name: "removed", type: "string" },
  { name: "name", type: "string" },
]);
const NEW = record("User", [
  { name: "name", type: "string" },
  { name: "id", type: "long" },
  { name: "tags", type: { type: "array", items: "string" }, default: ["a"] },
]);

/** Each kind of resolver: writer, value, reader and what that reads. */
const CASES: [SchemaLike, unknown, SchemaLike, unknown][] = [
  [OLD, { id: 1, removed: "x", name: "n" }, NEW, {
    name: "n",
    id: 1n,
    tags: ["a"],
  }],
  ["string", "a", "string", "a"],
  ["int", 5, "long", 5n],
  ["int", 5, "float", 5],
  ["long", 5n, "float", 5],
  ["int", 5, "double", 5],
  ["long", 5n, "double", 5],
  ["float", 0.5, "double", 0.5],
  ["string", "é", "bytes", new Uint8Array([0xc3, 0xa9])],
  ["bytes", new Uint8Array([0xc3, 0xa9]), "string", "é"],
  [
    { type: "array", items: "int" },
    [1, 2],
    { type: "array", items: "long" },
    [1n, 2n],
  ],
  [
    { type: "map", values: "int" },
    new Map([["k", 1]]),
    { type: "map", values: "long" },
    new Map([["k", 1n]]),
  ],
  [["null", "int"], { int: 5 }, "long", 5n],
  ["int", 5, ["null", "long"], { long: 5n }],
  [["null", "int"], null, ["null", "long"], null],
  [
    { type: "enum", name: "E", symbols: ["A", "B"] },
    "B",
    { type: "enum", name: "E", symbols: ["A"], default: "A" },
    "A",
  ],
  [
    { type: "fixed", name: "F", size: 2 },
    new Uint8Array([1, 2]),
    { type: "fixed", name: "F", size: 2 },
    new Uint8Array([1, 2]),
  ],
  [date, 20, "long", 20n],
  ["int", 20, date, 20],
];

/** Returns the bytes of a value as a view of part of a larger buffer. */
function encodeInFrame(schema: SchemaLike, value: unknown): Uint8Array {
  const bytes = new Uint8Array(createType(schema).toSyncBuffer(value));
  const frame = new Uint8Array(bytes.length + 8).fill(0xff);
  frame.set(bytes, 5);
  return frame.subarray(5, 5 + bytes.length);
}

describe("Resolver.fromBytes", () => {
  it("reads what the other methods read, from part of a buffer", async () => {
    for (const [writer, value, reader, expected] of CASES) {
      const resolver = createType(reader).createResolver(createType(writer));
      const bytes = encodeInFrame(writer, value);
      const { buffer } = bytes.slice();
      assertEquals(resolver.fromBytes(bytes), expected);
      assertEquals(resolver.readSync(new SyncReadableTap(buffer)), expected);
      assertEquals(await resolver.read(new ReadableTap(buffer)), expected);
    }
  });

  it("throws when bytes are missing or left over", () => {
    for (const [writer, value, reader] of CASES) {
      const resolver = createType(reader).createResolver(createType(writer));
      const bytes = encodeInFrame(writer, value);
      assertThrows(() => resolver.fromBytes(bytes.subarray(0, -1)));
      assertThrows(
        () =>
          resolver.fromBytes(
            new Uint8Array(bytes.buffer, 5, bytes.length + 1),
          ),
        Error,
        "Extra data after value",
      );
    }
  });

  it("reads a value that takes no bytes", () => {
    const nulls = createType("null");
    const resolver = nulls.createResolver(nulls);
    assertEquals(resolver.fromBytes(new Uint8Array(0)), null);
    const error = assertThrows(() => resolver.fromBytes(new Uint8Array(1)));
    // Not a TypeError, which is for what is not a Uint8Array.
    assertEquals((error as Error).name, "Error");
  });

  it("limits how many values can come out of no bytes", () => {
    const nulls = createType({ type: "array", items: "null" });
    const count = createType("long").toSyncBuffer(10_000_001n);
    const bytes = new Uint8Array([...new Uint8Array(count), 0]);
    assertThrows(
      () => nulls.createResolver(nulls).fromBytes(bytes),
      RangeError,
      "array items that take no bytes",
    );
  });

  it("returns plain views, also of a Node.js Buffer", () => {
    const resolver = createType("bytes").createResolver(createType("bytes"));
    for (const bytes of [new Uint8Array([9, 2, 97]), Buffer.from([9, 2, 97])]) {
      const value = resolver.fromBytes(bytes.subarray(1)) as Uint8Array;
      assertStrictEquals(value.constructor, Uint8Array);
      assertStrictEquals(value.buffer, bytes.buffer);
      assertEquals(value, new Uint8Array([97]));
    }
  });

  it("refuses anything but a Uint8Array", () => {
    const resolver = createType("long").createResolver(createType("int"));
    for (
      const value of [new Uint16Array([2]), new ArrayBuffer(1), [2], undefined]
    ) {
      assertThrows(
        () => resolver.fromBytes(value as unknown as Uint8Array),
        TypeError,
        "The bytes to read must be a Uint8Array",
      );
    }
  });
});
