import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

// These follow the text of the specification, under "Schema Resolution":
// https://avro.apache.org/docs/1.12.0/specification/#schema-resolution
// Other implementations can differ from it, and are not a reason to change them.

/** Writes the value with one schema and reads it with the other. */
function resolveSync(writer: SchemaLike, reader: SchemaLike, value: unknown) {
  const writerType = createType(writer);
  const resolver = createType(reader).createResolver(writerType);
  return resolver.readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

const UNMATCHED = "it does not match the reader's type";

describe("if both are unions, or only the reader's is", () => {
  // "The first schema in the reader's union that matches the selected writer's
  // union schema is recursively resolved against it."

  it("an int becomes a long when long comes before int", () => {
    // An int matches long, as it can be promoted to one.
    assertEquals(
      resolveSync(["int", "long"], ["long", "int"], { int: 1 }),
      { long: 1n },
    );
  });

  it("an int stays an int when int comes before long", () => {
    assertEquals(
      resolveSync(["long", "int"], ["int", "long"], { int: 1 }),
      { int: 1 },
    );
  });

  it("a long skips an int branch, which it does not match", () => {
    assertEquals(
      resolveSync(["long", "int"], ["int", "long"], { long: 1n }),
      { long: 1n },
    );
  });

  it("an int written without a union uses the first match too", () => {
    assertEquals(resolveSync("int", ["long", "int"], 1), { long: 1n });
  });
});

describe("if a branch was removed from a union", () => {
  // "If none match, an error is signalled", for the selected writer's schema.

  it("a value of another branch is read", () => {
    assertEquals(resolveSync(["int", "long"], ["int"], { int: 1 }), { int: 1 });
  });

  it("a value of the removed branch is an error", () => {
    assertThrows(
      () => resolveSync(["int", "long"], ["int"], { long: 1n }),
      Error,
      `Cannot read a value of branch 1 of the writer's union: ${UNMATCHED}`,
    );
  });

  it("async reads do the same", async () => {
    const writer = createType(["int", "long"]);
    const resolver = createType(["int"]).createResolver(writer);
    const tapOf = (value: unknown) =>
      new ReadableTap(writer.toSyncBuffer(value));
    assertEquals(await resolver.read(tapOf({ int: 1 })), { int: 1 });
    await assertRejects(
      () => resolver.read(tapOf({ long: 1n })),
      Error,
      UNMATCHED,
    );
  });

  it("only the array items that use it are an error", () => {
    const writer: SchemaLike = { type: "array", items: ["int", "string"] };
    const reader: SchemaLike = { type: "array", items: ["int"] };
    const ints = [{ int: 1 }, { int: 2 }];
    assertEquals(resolveSync(writer, reader, ints), ints);
    assertThrows(
      () => resolveSync(writer, reader, [...ints, { string: "a" }]),
      Error,
      UNMATCHED,
    );
  });

  it("a union without any match is refused before reading", () => {
    assertThrows(
      () => createType(["int"]).createResolver(createType(["null", "string"])),
      Error,
      "no branch of the writer's union matches the reader's type",
    );
  });
});

describe("if the writer's is a union, but the reader's is not", () => {
  // "If the reader's schema matches the selected writer's schema, it is
  // recursively resolved against it. If they do not match, an error is
  // signalled."

  it("an int is read as an int", () => {
    assertEquals(resolveSync(["int", "long"], "int", { int: 1 }), 1);
  });

  it("a long is an error for an int", () => {
    assertThrows(
      () => resolveSync(["int", "long"], "int", { long: 1n }),
      Error,
      UNMATCHED,
    );
  });

  it("an int is promoted to a long", () => {
    assertEquals(resolveSync(["int", "long"], "long", { int: 1 }), 1n);
  });

  it("a field that can no longer be null is read when it is not", () => {
    const row = (type: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Row",
      fields: [{ name: "id", type }],
    });
    assertEquals(
      resolveSync(row(["null", "int"]), row("int"), { id: { int: 1 } }),
      { id: 1 },
    );
    assertThrows(
      () => resolveSync(row(["null", "int"]), row("int"), { id: null }),
      Error,
      UNMATCHED,
    );
  });

  it("an array is read as an array", () => {
    const array: SchemaLike = { type: "array", items: "int" };
    assertEquals(resolveSync(["null", array], array, { array: [1] }), [1]);
  });

  it("a map is read as a map", () => {
    const map: SchemaLike = { type: "map", values: "int" };
    const value = new Map([["a", 1]]);
    assertEquals(resolveSync(["null", map], map, { map: value }), value);
  });

  it("a logical type is read as that logical type", () => {
    const date: SchemaLike = { type: "int", logicalType: "time-millis" };
    assertEquals(resolveSync(["null", date], date, { int: 5 }), 5);
  });

  it("a record can contain itself in an array", () => {
    const tree = (type: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Tree",
      fields: [{ name: "children", type }],
    });
    const array: SchemaLike = { type: "array", items: "Tree" };
    assertEquals(
      resolveSync(tree(["null", array]), tree(array), {
        children: { array: [{ children: { array: [] } }] },
      }),
      { children: [{ children: [] }] },
    );
  });

  it("a record can contain itself in a map", () => {
    const tree = (type: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Tree",
      fields: [{ name: "children", type }],
    });
    const map: SchemaLike = { type: "map", values: "Tree" };
    assertEquals(
      resolveSync(tree(["null", map]), tree(map), {
        children: { map: new Map([["a", { children: { map: new Map() } }]]) },
      }),
      { children: new Map([["a", { children: new Map() }]]) },
    );
  });

  it("a record can contain itself", () => {
    const list = (next: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Node",
      fields: [{ name: "next", type: next }],
    });
    // Every list ends with a null, which a reader without a union cannot read.
    assertThrows(
      () => resolveSync(list(["null", "Node"]), list("Node"), { next: null }),
      Error,
      UNMATCHED,
    );
  });
});
