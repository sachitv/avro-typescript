/** Checks that skipping a value with a corrupt length fails, not rewinds. */
import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../../serialization/tap.ts";
import { SyncReadableTap } from "../../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../../../type/create_type.ts";

const ARRAY: SchemaLike = { type: "array", items: "int" };
const MAP: SchemaLike = { type: "map", values: "int" };

describe("skipping a corrupt length", () => {
  const cases: [name: string, schema: SchemaLike, bytes: number[]][] = [
    ["string", "string", [5]],
    ["bytes", "bytes", [5]],
    // A block of -1 items, so its byte size follows.
    ["array block", ARRAY, [1, 5, 2, 0]],
    ["map block", MAP, [1, 5, 2, 0]],
  ];
  for (const [name, schema, bytes] of cases) {
    it(`throws for a ${name} of -3 bytes`, async () => {
      const type = createType(schema);
      const { buffer } = Uint8Array.from(bytes);
      const message = "Cannot skip a negative length: -3";
      await assertRejects(
        () => type.skip(new ReadableTap(buffer)),
        RangeError,
        message,
      );
      assertThrows(
        () => type.skipSync(new SyncReadableTap(buffer)),
        RangeError,
        message,
      );
    });
  }

  it("still skips empty values and blocks of zero-size items", async () => {
    const nulls: SchemaLike = { type: "array", items: "null" };
    const valid: [SchemaLike, number[]][] = [["string", [0]], ["bytes", [0]], [
      nulls,
      [5, 0, 0],
    ]];
    for (const [schema, bytes] of valid) {
      const type = createType(schema);
      const { buffer } = Uint8Array.from(bytes);
      const tap = new ReadableTap(buffer);
      await type.skip(tap);
      const syncTap = new SyncReadableTap(buffer);
      type.skipSync(syncTap);
      assertEquals([tap.getPos(), syncTap.getPos()], [
        bytes.length,
        bytes.length,
      ]);
    }
  });
});
