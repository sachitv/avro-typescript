import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { Buffer } from "node:buffer";
import vm from "node:vm";
import { checkIsUint8Array } from "../check_is_uint8_array.ts";

describe("checkIsUint8Array", () => {
  it("accepts a Uint8Array, a subclass and one from another realm", () => {
    checkIsUint8Array(new Uint8Array(0), "It");
    checkIsUint8Array(new Uint8Array(4).subarray(1), "It");
    checkIsUint8Array(Buffer.from([1]), "It");
    checkIsUint8Array(vm.runInNewContext("new Uint8Array(2)"), "It");
  });

  it("refuses everything else, with the name it was given", () => {
    for (
      const value of [
        undefined,
        null,
        0,
        "ab",
        [1, 2],
        Object.create(null),
        new ArrayBuffer(2),
        new DataView(new ArrayBuffer(2)),
        new Uint8ClampedArray(2),
        new Uint16Array(2),
      ]
    ) {
      assertThrows(
        () => checkIsUint8Array(value, "The target"),
        TypeError,
        "The target must be a Uint8Array",
      );
    }
  });
});
