import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

/*
 * The Avro specification, under "Sort Order": "string data is compared
 * lexicographically by Unicode code point. Note that since UTF-8 is used as the
 * binary encoding for strings, sorting of bytes and string binary data is
 * identical."
 */
describe("the order of strings", () => {
  const type = createType({
    type: "record",
    name: "R",
    fields: [{ name: "s", type: "string" }],
  });
  const first = { s: "\uffff" };
  const second = { s: "\u{10000}" };

  it("is by code point for values", () => {
    assertEquals(type.compare(first, second), -1);
  });

  it("is by code point for binary data", () => {
    const tap = (value: unknown) =>
      new SyncReadableTap(type.toSyncBuffer(value));
    assertEquals(type.matchSync(tap(first), tap(second)), -1);
  });
});
