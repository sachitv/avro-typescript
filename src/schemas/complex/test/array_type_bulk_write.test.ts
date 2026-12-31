import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncWritableTap } from "../../../serialization/tap_sync.ts";
import { createType } from "../../../type/create_type.ts";

/** Writes an array with a tap that takes one item at a time. */
function writeSeparately(items: string, value: unknown[]): Uint8Array {
  const buffer = new ArrayBuffer(16 * value.length + 32);
  const tap = new SyncWritableTap(buffer);
  createType({ type: "array", items }).writeSync(tap, value);
  return new Uint8Array(buffer, 0, tap.getPos());
}

const ITEMS: Record<string, { item: (i: number) => unknown; bad: unknown }> = {
  int: { item: (i) => (i - 1500) * 700_001, bad: 0.5 },
  float: { item: (i) => i / 3, bad: "1" },
  double: { item: (i) => i / 3, bad: null },
  boolean: { item: (i) => i % 3 === 0, bad: 1 },
};

describe("arrays that are written in bulk", () => {
  // More items than there is room made for at once.
  const LENGTH = 3000;

  for (const [items, { item, bad }] of Object.entries(ITEMS)) {
    it(`have the same bytes as one ${items} at a time`, () => {
      const value = Array.from({ length: LENGTH }, (_, i) => item(i));
      for (const length of [0, 1, 1023, 1024, 1025, LENGTH]) {
        const part = value.slice(0, length);
        const expected = writeSeparately(items, part);
        for (const validate of [true, false]) {
          const type = createType({ type: "array", items }, { validate });
          assertEquals(new Uint8Array(type.toSyncBuffer(part)), expected);
        }
      }
    });

    it(`report which ${items} is not valid`, () => {
      const type = createType({ type: "array", items });
      for (const index of [0, 5, 2000]) {
        const value = Array.from({ length: LENGTH }, (_, i) => item(i));
        value[index] = bad;
        assertThrows(() => type.toSyncBuffer(value), Error, `path: ${index}`);
      }
    });
  }

  it("write items that are not checked like the item type does", () => {
    const type = createType({ type: "array", items: "double" }, {
      validate: false,
    });
    const value = [1, "2", 3];
    assertEquals(
      new Uint8Array(type.toSyncBuffer(value)),
      new Uint8Array(type.toSyncBuffer([1, 2, 3])),
    );
  });
});
