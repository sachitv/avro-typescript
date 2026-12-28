import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { SchemaLike } from "../create_type.ts";
import { createType } from "../create_type.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";

/** Writes the value with one schema and reads it with the other. */
function resolveSync(writer: SchemaLike, reader: SchemaLike, value: unknown) {
  const writerType = createType(writer);
  const resolver = createType(reader).createResolver(writerType);
  return resolver.readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

describe("the branch a union is read into", () => {
  it("keeps bytes as bytes after a string branch", () => {
    const schema: SchemaLike = ["string", "bytes"];
    const value = { bytes: new Uint8Array([0xff, 0xfe]) };
    assertEquals(resolveSync(schema, schema, value), value);
  });

  it("keeps every digit of a long after a double branch", () => {
    const schema: SchemaLike = ["double", "long"];
    const value = { long: 9007199254740993n };
    assertEquals(resolveSync(schema, schema, value), value);
  });

  it("is the same for async reads", async () => {
    const type = createType(["string", "bytes"]);
    const value = { bytes: new Uint8Array([0xff, 0xfe]) };
    const tap = new ReadableTap(type.toSyncBuffer(value));
    assertEquals(await type.createResolver(type).read(tap), value);
  });

  it("is the writer's own type when the writer has no union", () => {
    assertEquals(resolveSync("int", ["long", "int"], 7), { int: 7 });
  });

  it("stays int when the reader has long before int", () => {
    const value = { int: 1 };
    assertEquals(resolveSync(["int", "long"], ["long", "int"], value), value);
  });

  it("stays long when the reader has int before long", () => {
    const value = { long: 1n };
    assertEquals(resolveSync(["long", "int"], ["int", "long"], value), value);
  });

  it("is the record of the same name, not one with an alias for it", () => {
    const writer: SchemaLike = {
      type: "record",
      name: "Point",
      fields: [{ name: "x", type: "int" }],
    };
    const renamed: SchemaLike = {
      type: "record",
      name: "Other",
      aliases: ["Point"],
      fields: [{ name: "x", type: "int" }],
    };
    const value = { x: 1 };
    assertEquals(resolveSync(writer, [renamed, writer], value), {
      Point: value,
    });
  });

  it("is the first that fits when none has the writer's type", () => {
    assertEquals(resolveSync("int", ["string", "double", "long"], 7), {
      double: 7,
    });
  });

  it("is not a logical type for plain data", () => {
    const uuid: SchemaLike = { type: "string", logicalType: "uuid" };
    assertEquals(resolveSync("string", ["bytes", uuid], "hello"), {
      bytes: new TextEncoder().encode("hello"),
    });
  });

  it("is the logical type for data written with it", () => {
    const time: SchemaLike = { type: "int", logicalType: "time-millis" };
    assertEquals(resolveSync(time, ["long", time], 5), { int: 5 });
  });

  it("is another one when the record of the same name does not fit", () => {
    const writer: SchemaLike = {
      type: "record",
      name: "Point",
      fields: [{ name: "x", type: "int" }],
    };
    const needsMore: SchemaLike = {
      type: "record",
      name: "Point",
      fields: [{ name: "y", type: "int" }],
    };
    const renamed: SchemaLike = {
      type: "record",
      name: "Other",
      aliases: ["Point"],
      fields: [{ name: "x", type: "int" }],
    };
    const value = { x: 1 };
    assertEquals(resolveSync(writer, [needsMore, renamed], value), {
      Other: value,
    });
  });

  it("is found quickly for a record that contains itself twice", () => {
    // Needs one resolver for each pair of records: the union tries Node before
    // Other, and Node leads back to the union from both of its fields.
    const node = (type: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Node",
      fields: [{ name: "left", type }, { name: "right", type }],
    });
    const other: SchemaLike = {
      type: "record",
      name: "Other",
      aliases: ["Node"],
      fields: [],
    };
    const value = { left: { Node: { left: null, right: null } }, right: null };
    assertEquals(
      resolveSync(
        node(["null", "Node"]),
        [other, node(["null", "Other", "Node"])],
        value,
      ),
      { Node: value },
    );
  });
});
