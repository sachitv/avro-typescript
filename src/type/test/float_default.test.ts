import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

/*
 * The Avro specification: "float: single precision (32-bit) IEEE 754
 * floating-point number". So a default has the value that reading it from data
 * would give, as in Avro's Java and C++ libraries.
 */
describe("the default of a float field", () => {
  const reader = createType({
    type: "record",
    name: "R",
    fields: [{ name: "f", type: "float", default: 0.1 }],
  });

  const writer = createType({ type: "record", name: "R", fields: [] });
  const filledIn = reader.createResolver(writer).readSync(
    new SyncReadableTap(writer.toSyncBuffer({})),
  );

  it("is a 32-bit value when it is filled in", () => {
    assertEquals(filledIn, { f: Math.fround(0.1) });
  });

  it("is the same as the value written and read", () => {
    const written = reader.toSyncBuffer({ f: 0.1 });
    assertEquals(filledIn, reader.fromSyncBuffer(written));
  });

  // 1e11 is not a 32-bit float: the nearest one is 99999997952.
  for (const value of [0.1, 100000000000, 2147483648]) {
    it(`is still ${value} in the schema`, () => {
      const type = createType({
        type: "record",
        name: "R",
        fields: [{ name: "f", type: "float", default: value }],
      });
      const { fields } = type.toJSON() as { fields: { default: number }[] };
      assertEquals(fields[0].default, value);
    });
  }
});
