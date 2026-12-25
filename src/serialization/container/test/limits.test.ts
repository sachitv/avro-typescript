import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { InvalidBlockError } from "../errors.ts";
import { assertBlockWithinLimit, checkByteLimit } from "../limits.ts";

describe("checkByteLimit", () => {
  it("returns a positive safe integer", () => {
    for (const limit of [1, 4096, Number.MAX_SAFE_INTEGER]) {
      assertEquals(checkByteLimit("maxBlockBytes", limit), limit);
    }
  });

  it("refuses anything else", () => {
    for (const limit of [0, -1, 1.5, NaN, Infinity, 2 ** 53]) {
      assertThrows(
        () => checkByteLimit("maxBlockBytes", limit),
        RangeError,
        `maxBlockBytes must be a positive safe integer, got ${limit}`,
      );
    }
  });
});

describe("assertBlockWithinLimit", () => {
  it("accepts a block of exactly the limit", () => {
    assertBlockWithinLimit(40, 8, 8);
  });

  it("refuses a larger block, naming its offset", () => {
    const error = assertThrows(
      () => assertBlockWithinLimit(40, 9, 8),
      InvalidBlockError,
      "block at offset 40: 9 bytes of data, more than maxBlockBytes (8)",
    );
    assertEquals(error.blockOffset, 40);
  });
});
