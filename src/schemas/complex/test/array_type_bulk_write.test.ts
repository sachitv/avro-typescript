import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncWritableTap } from "../../../serialization/tap_sync.ts";
import { createType } from "../../../type/create_type.ts";
import { ValidationError } from "../../error.ts";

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
      for (const index of [0, 5, 1023, 1024, 1025, LENGTH - 1]) {
        const value = Array.from({ length: LENGTH }, (_, i) => item(i));
        value[index] = bad;
        const error = assertThrows(
          () => type.toSyncBuffer(value),
          ValidationError,
        );
        assertEquals(error.message.split("path: ")[1], `${index}`);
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

  it("write all other items after one that is not checked", () => {
    const type = createType({ type: "array", items: "double" }, {
      validate: false,
    });
    // Over the number of items that room is made for at once.
    const value: unknown[] = Array.from({ length: LENGTH }, (_, i) => i);
    const expected = writeSeparately("double", value);
    for (const index of [0, 1, 1023, 1024, LENGTH - 1]) {
      value[index] = `${index}`;
    }
    assertEquals(new Uint8Array(type.toSyncBuffer(value)), expected);
  });

  it("write other items as the type of one item does", () => {
    const write = (items: string, value: unknown[]) => () =>
      new Uint8Array(
        createType({ type: "array", items }, { validate: false })
          .toSyncBuffer(value),
      );
    assertEquals(
      write("boolean", [true, 0, "a", null, false])(),
      write("boolean", [true, false, true, false, false])(),
    );
    assertThrows(write("int", [1, 0.5]), RangeError);
    assertThrows(write("int", [1, 2 ** 31]), RangeError);
  });

  it("do not read an item again when it is not valid", () => {
    for (const [items, { item, bad }] of Object.entries(ITEMS)) {
      const type = createType({ type: "array", items });
      let reads = 0;
      const value = [item(0)];
      Object.defineProperty(value, 1, {
        enumerable: true,
        get: () => reads++ === 0 ? bad : item(1),
      });
      assertThrows(() => type.toSyncBuffer(value), Error, `type: ${items}`);
    }
  });

  it("refuse objects with a length that are not iterable", async () => {
    for (const items of Object.keys(ITEMS)) {
      const type = createType({ type: "array", items }, { validate: false });
      // A function has a length too, such as an inherited `constructor`.
      for (const value of [{ length: 1 }, Object]) {
        assertThrows(() => type.toSyncBuffer(value), TypeError, "iterable");
        await assertRejects(() => type.toBuffer(value), TypeError, "iterable");
      }
    }
  });

  it("write typed arrays that are not checked", () => {
    for (const items of ["int", "float", "double"]) {
      const type = createType({ type: "array", items }, { validate: false });
      assertEquals(
        new Uint8Array(type.toSyncBuffer(new Float32Array([1, 2]))),
        new Uint8Array(type.toSyncBuffer([1, 2])),
      );
    }
  });
});
