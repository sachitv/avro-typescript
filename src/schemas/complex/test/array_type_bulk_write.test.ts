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
  // The last of 1023 and of 3000 items is true, as a 0 may be there anyway.
  boolean: { item: (i) => i % 3 !== 1, bad: 1 },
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
    for (const items of ["float", "double"]) {
      const type = createType({ type: "array", items }, { validate: false });
      assertEquals(
        new Uint8Array(type.toSyncBuffer([1, "2", 3])),
        new Uint8Array(type.toSyncBuffer([1, 2, 3])),
      );
    }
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

  it("use an iterator of the array's own when not checked", async () => {
    for (const [items, { item }] of Object.entries(ITEMS)) {
      const type = createType({ type: "array", items }, { validate: false });
      const value = Object.assign([item(0), item(1)], {
        *[Symbol.iterator]() {
          yield item(2);
          yield item(0);
        },
      });
      const expected = writeSeparately(items, [item(2), item(0)]);
      assertEquals(new Uint8Array(type.toSyncBuffer(value)), expected);
      assertEquals(new Uint8Array(await type.toBuffer(value)), expected);
    }
  });

  it("have as many items as the count in front of them says", () => {
    for (const [items, { item }] of Object.entries(ITEMS)) {
      const value = [item(0), item(1), item(2)];
      const expected = writeSeparately(items, value);
      for (const validate of [true, false]) {
        const type = createType({ type: "array", items }, { validate });
        let reads = 0;
        const shrinking = new Proxy(value, {
          get(target, key) {
            if (key === "length") {
              return reads++ === 0 ? 3 : 1;
            }
            return Reflect.get(target, key);
          },
        });
        assertEquals(new Uint8Array(type.toSyncBuffer(shrinking)), expected);
      }
    }
  });

  it("do not check items of other types without validation", () => {
    const schema = {
      type: "array",
      items: { type: "fixed", name: "F", size: 2 },
    } as const;
    const value = [new Uint8Array([7])];
    const type = createType(schema, { validate: false });
    assertEquals([...new Uint8Array(type.toSyncBuffer(value))], [2, 7, 0]);
    assertThrows(() => createType(schema).toSyncBuffer(value), ValidationError);
  });
});
