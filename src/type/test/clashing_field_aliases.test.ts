import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

/*
 * The Avro specification: "Aliases are alternative names, and thus subject to
 * the same uniqueness constraints as names." And for names: "It is an error to
 * define multiple fields or enum symbols with the same name in a single type."
 */
const record = (...fields: object[]) =>
  createType({
    type: "record",
    name: "R",
    fields: fields.map((field) => ({ type: "int", default: 0, ...field })),
  });
const writer = record({ name: "a" }, { name: "b" });

function read(reader: ReturnType<typeof record>): unknown {
  const tap = new SyncReadableTap(writer.toSyncBuffer({ a: 1, b: 2 }));
  return reader.createResolver(writer).readSync(tap);
}

describe("an alias of a field in the reader's schema", () => {
  it("can be a name that no other field has", () => {
    const reader = record({ name: "a" }, { name: "c", aliases: ["b"] });
    assertEquals(read(reader), { a: 1, c: 2 });
  });

  it("can be the name of its own field", () => {
    const reader = record({ name: "a", aliases: ["a"] }, { name: "b" });
    assertEquals(read(reader), { a: 1, b: 2 });
  });

  it("cannot be the name of an earlier field", () => {
    assertThrows(
      () => read(record({ name: "a" }, { name: "c", aliases: ["a"] })),
      Error,
      "Alias a of field c in R is also a name or an alias of field a.",
    );
  });

  it("cannot be the name of a later field", () => {
    assertThrows(
      () => read(record({ name: "c", aliases: ["a"] }, { name: "a" })),
      Error,
      "Alias a of field c in R is also a name or an alias of field a.",
    );
  });

  it("cannot be an alias of another field", () => {
    assertThrows(
      () =>
        read(
          record({ name: "c", aliases: ["a"] }, { name: "d", aliases: ["a"] }),
        ),
      Error,
      "Alias a of field d in R is also a name or an alias of field c.",
    );
  });
});

describe("a schema with a clashing alias", () => {
  it("can still read its own data", () => {
    const type = record({ name: "a" }, { name: "c", aliases: ["a"] });
    const value = { a: 1, c: 2 };
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });
});
