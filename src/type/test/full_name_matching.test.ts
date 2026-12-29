import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * A deliberate difference from the Avro specification, which is also described
 * in the README. Under "Schema Resolution" the specification says that schemas
 * match if:
 *
 * - both schemas are enums whose (unqualified) names match
 * - both schemas are fixed whose sizes and (unqualified) names match
 * - both schemas are records with the same (unqualified) name
 *
 * This library compares full names instead. Types that only share a short name
 * are often different types, and taking one for the other in a union would
 * silently give the wrong branch. An alias allows it where it is meant.
 */

function read(writer: SchemaLike, reader: SchemaLike, value: unknown): unknown {
  const writerType = createType(writer);
  return createType(reader).createResolver(writerType).readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

const named = {
  record: { type: "record", fields: [{ name: "id", type: "int" }] },
  enum: { type: "enum", symbols: ["A", "B"] },
  fixed: { type: "fixed", size: 2 },
};
const cases: [kind: string, schema: object, value: unknown][] = [
  ["record", named.record, { id: 1 }],
  ["enum", named.enum, "B"],
  ["fixed", named.fixed, new Uint8Array([1, 2])],
];

for (const [kind, schema, value] of cases) {
  describe(`reading a ${kind} of another namespace`, () => {
    const writer = { ...schema, name: "a.T" } as SchemaLike;

    it("is refused when only the unqualified name is the same", () => {
      assertThrows(
        () => read(writer, { ...schema, name: "b.T" } as SchemaLike, value),
        Error,
        "Schema evolution not supported from writer type: a.T to reader type: b.T",
      );
    });

    it("works with the old full name as an alias", () => {
      const reader = { ...schema, name: "b.T", aliases: ["a.T"] };
      assertEquals(read(writer, reader as SchemaLike, value), value);
    });

    it("skips a union branch with only the same unqualified name", () => {
      const reader = [
        { ...schema, name: "b.T" },
        { ...schema, name: "a.T" },
      ] as SchemaLike;
      assertEquals(read(writer, reader, value), { "a.T": value });
    });
  });
}
