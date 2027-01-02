import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../type/create_type.ts";
import { compareNumbers } from "../compare_numbers.ts";
import { DirectSyncReadableTap } from "../direct_tap_sync.ts";
import { ReadableTap } from "../tap.ts";
import { SyncReadableTap } from "../tap_sync.ts";

/** In their order. */
const NUMBERS = [-Infinity, -1.5, 0, 1, Infinity, NaN];

describe("compareNumbers", () => {
  it("compares numbers by their value", () => {
    assertEquals(compareNumbers(1, 2), -1);
    assertEquals(compareNumbers(2, 1), 1);
    assertEquals(compareNumbers(2, 2), 0);
    assertEquals(compareNumbers(-0, 0), 0);
  });

  it("puts NaN after all others, and makes it equal to itself", () => {
    assertEquals(compareNumbers(NaN, Infinity), 1);
    assertEquals(compareNumbers(Infinity, NaN), -1);
    assertEquals(compareNumbers(NaN, NaN), 0);
  });
});

for (const name of ["float", "double"] as const) {
  describe(`the order of a ${name}`, () => {
    const type = createType(name);

    it("is the same for values and for encoded data", async () => {
      for (const [i, a] of NUMBERS.entries()) {
        for (const [j, b] of NUMBERS.entries()) {
          const expected = Math.sign(i - j);
          assertEquals(type.compare(a, b), expected);
          const [x, y] = [a, b].map((value) => type.toSyncBuffer(value));
          assertEquals(
            await type.match(new ReadableTap(x), new ReadableTap(y)),
            expected,
          );
          assertEquals(
            type.matchSync(new SyncReadableTap(x), new SyncReadableTap(y)),
            expected,
          );
          const [u, v] = [x, y].map((buffer) =>
            new DirectSyncReadableTap(new Uint8Array(buffer))
          );
          assertEquals(type.matchSync(u, v), expected);
        }
      }
    });

    it("is the same for every NaN and both zeros", () => {
      // The signs, and the bits after the exponent, of data from elsewhere.
      const [low, signaling] = name === "float" ? [0xc0, 0x80] : [0xf8, 0xf0];
      const size = name === "float" ? 4 : 8;
      const make = (first: number, ...last: number[]) =>
        Uint8Array.from([
          first,
          ...Array(size - 1 - last.length).fill(0),
          ...last,
        ]);
      const groups = [
        [make(0), make(0, 0x80)],
        [
          make(0, low, 0x7f),
          make(0, low, 0xff),
          make(5, low, 0x7f),
          make(1, signaling, 0x7f),
        ],
      ];
      groups.forEach((first, i) =>
        groups.forEach((second, j) => {
          for (const x of first) {
            for (const y of second) {
              const [a, b] = [x, y].map((data) =>
                type.fromSyncBuffer(data.buffer)
              );
              const taps = [x, y].map((data) =>
                new SyncReadableTap(data.buffer)
              );
              assertEquals(Number.isNaN(a), i === 1);
              assertEquals(type.compare(a, b), i - j);
              assertEquals(type.matchSync(taps[0], taps[1]), i - j);
            }
          }
        })
      );
    });

    it("can be used for sorting", () => {
      const values = [3, NaN, 1, NaN, 2];
      values.sort((a, b) => type.compare(a, b));
      assertEquals(values, [1, 2, 3, NaN, NaN]);
    });
  });
}
