import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { Buffer } from "node:buffer";
import vm from "node:vm";
import { isUint8Array } from "../is_uint8_array.ts";

describe("isUint8Array", () => {
  it("accepts a Uint8Array, a subclass and one from another realm", () => {
    assertEquals(isUint8Array(new Uint8Array(2)), true);
    assertEquals(isUint8Array(new Uint8Array(4).subarray(1)), true);
    assertEquals(isUint8Array(Buffer.from([1])), true);
    const foreign = vm.runInNewContext("new Uint8Array(2)");
    assertEquals(foreign instanceof Uint8Array, false);
    assertEquals(isUint8Array(foreign), true);
  });

  it("refuses everything else", () => {
    for (
      const value of [
        undefined,
        null,
        0,
        "ab",
        [1, 2],
        { length: 2 },
        new ArrayBuffer(2),
        new DataView(new ArrayBuffer(2)),
        new Uint8ClampedArray(2),
        new Int8Array(2),
        new Uint16Array(2),
      ]
    ) {
      assertEquals(isUint8Array(value), false);
    }
  });
});
