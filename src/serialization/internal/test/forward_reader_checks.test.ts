import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import vm from "node:vm";
import { assertByteCount, assertChunk } from "../forward_reader_checks.ts";

describe("assertByteCount", () => {
  it("accepts integers from 0", () => {
    for (const count of [0, 1, 2 ** 40]) {
      assertByteCount("peek", count);
    }
  });

  it("refuses other numbers, and names the method", () => {
    for (const count of [-1, 1.5, NaN, Infinity]) {
      assertThrows(
        () => assertByteCount("peek", count),
        RangeError,
        `peek(${count}): expected a non-negative integer byte count`,
      );
    }
  });
});

describe("assertChunk", () => {
  it("accepts a Uint8Array, also from another realm", () => {
    assertChunk(new Uint8Array(0));
    assertChunk(vm.runInNewContext("new Uint8Array(2)"));
  });

  it("refuses everything else, and says what it got", () => {
    for (
      const [chunk, got] of [
        [undefined, "[object Undefined]"],
        [null, "[object Null]"],
        ["ab", "[object String]"],
        [[1], "[object Array]"],
        [new ArrayBuffer(1), "[object ArrayBuffer]"],
        [new Uint16Array(1), "[object Uint16Array]"],
      ] as const
    ) {
      assertThrows(
        () => assertChunk(chunk),
        TypeError,
        `Expected Uint8Array chunks, got ${got}`,
      );
    }
  });
});
