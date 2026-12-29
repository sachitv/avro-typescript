import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

/*
 * The Avro specification: "float: single precision (32-bit) IEEE 754
 * floating-point number", and an int or a long "is promotable to" one. So the
 * result has to be a value that a float can hold.
 */
const cases: [writer: string, value: number | bigint, expected: number][] = [
  ["int", 16777217, 16777216],
  ["int", 2147483647, 2147483648],
  ["int", 16777216, 16777216],
  ["long", 16777217n, 16777216],
  ["long", 9007199254740993n, 9007199254740992],
  // Rounded in one step: through a 64-bit number it would be 2 ** 60.
  ["long", 2n ** 60n + 2n ** 36n + 1n, 2 ** 60 + 2 ** 37],
];

for (const [writer, value, expected] of cases) {
  describe(`reading the ${writer} ${value} as a float`, () => {
    const writerType = createType(writer);
    const resolver = createType("float").createResolver(writerType);

    it("gives a 32-bit value", async () => {
      const tap = new ReadableTap(await writerType.toBuffer(value));
      assertEquals(await resolver.read(tap), expected);
    });

    it("gives a 32-bit value synchronously", () => {
      const tap = new SyncReadableTap(writerType.toSyncBuffer(value));
      assertEquals(resolver.readSync(tap), expected);
    });
  });
}
