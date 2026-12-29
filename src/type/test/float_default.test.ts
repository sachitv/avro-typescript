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

  it("is a 32-bit value when it is filled in", () => {
    const writer = createType({ type: "record", name: "R", fields: [] });
    const tap = new SyncReadableTap(writer.toSyncBuffer({}));
    assertEquals(reader.createResolver(writer).readSync(tap), {
      f: Math.fround(0.1),
    });
  });

  it("is the same as the value written and read", () => {
    const value = reader.fromSyncBuffer(reader.toSyncBuffer({ f: 0.1 }));
    assertEquals(value, { f: Math.fround(0.1) });
  });

  it("stays as it was in the schema", () => {
    const { fields } = reader.toJSON() as { fields: { default: number }[] };
    assertEquals(fields[0].default, 0.1);
  });
});
