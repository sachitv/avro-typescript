import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * The Avro specification: "Aliases are alternative names, and thus subject to
 * the same uniqueness constraints as names." And for names: "A schema or
 * protocol may not contain multiple definitions of a fullname."
 *
 * In a union, such an alias makes it unclear which type is meant.
 */
function record(name: string, type: string, ...aliases: string[]): SchemaLike {
  return { type: "record", name, aliases, fields: [{ name: "f", type }] };
}

function read(writer: SchemaLike, reader: SchemaLike, value: unknown): unknown {
  const writerType = createType(writer);
  return createType(reader).createResolver(writerType).readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

const B = record("B", "int");
const MESSAGE =
  "Cannot tell which type of the union to read B as: it is a name or an alias of ";

describe("an alias of a type in the reader's union", () => {
  it("can be a name that no other type has", () => {
    const reader = [record("A", "long", "B"), record("C", "int")];
    assertEquals(read(B, reader, { f: 7 }), { A: { f: 7n } });
  });

  it("can be the name of its own type", () => {
    const reader = [record("A", "long"), record("B", "int", "B")];
    assertEquals(read(B, reader, { f: 7 }), { B: { f: 7 } });
  });

  it("cannot be the name of a later type", () => {
    const reader = [record("A", "long", "B"), B];
    assertThrows(() => read(B, reader, { f: 7 }), Error, `${MESSAGE}A and B.`);
  });

  it("cannot be the name of an earlier type", () => {
    const reader = [B, record("A", "long", "B")];
    assertThrows(() => read(B, reader, { f: 7 }), Error, `${MESSAGE}B and A.`);
  });

  it("cannot be an alias of another type", () => {
    const reader = [record("A", "long", "B"), record("C", "int", "B")];
    assertThrows(() => read(B, reader, { f: 7 }), Error, `${MESSAGE}A and C.`);
  });

  it("cannot be the name of an enum", () => {
    const letters = { type: "enum", name: "B", symbols: ["X"] };
    const reader = [{ ...letters, name: "A", aliases: ["B"] }, letters];
    assertThrows(() => read(letters, reader, "X"), Error, `${MESSAGE}A and B.`);
  });

  it("cannot be the name of a fixed type with a logical type", () => {
    const fixed = { type: "fixed", name: "A", size: 12, aliases: ["B"] };
    const duration = {
      type: "fixed",
      name: "B",
      size: 12,
      logicalType: "duration",
    };
    const value = { months: 1, days: 2, millis: 3 };
    assertThrows(
      () => read(duration, [fixed, duration], value),
      Error,
      `${MESSAGE}A and B.`,
    );
  });
});

describe("a union with a clashing alias", () => {
  const union = [record("A", "long", "B"), B, record("C", "int")];

  it("can still read its own data", () => {
    const type = createType(union);
    const value = { B: { f: 7 } };
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });

  it("still reads types with another name", () => {
    assertEquals(read(union, union, { C: { f: 7 } }), { C: { f: 7 } });
  });

  it("refuses a value of the unclear type", () => {
    assertThrows(() => read(union, union, { B: { f: 7 } }), Error, MESSAGE);
  });

  it("refuses a value of the unclear type asynchronously", async () => {
    const type = createType(union);
    const tap = new ReadableTap(await type.toBuffer({ B: { f: 7 } }));
    await assertRejects(
      () => type.createResolver(type).read(tap),
      Error,
      MESSAGE,
    );
  });
});
