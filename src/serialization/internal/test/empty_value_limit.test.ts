import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { claimEmptyValues, MAX_EMPTY_VALUES } from "../empty_value_limit.ts";

describe("claimEmptyValues", () => {
  it("returns how many are left", () => {
    assertEquals(claimEmptyValues(10, 4), 6);
    assertEquals(claimEmptyValues(MAX_EMPTY_VALUES, MAX_EMPTY_VALUES), 0);
    assertEquals(claimEmptyValues(0, 0), 0);
  });

  it("refuses more than are left", () => {
    for (const values of [5, 2 ** 80, Infinity]) {
      assertThrows(
        () => claimEmptyValues(4, values),
        RangeError,
        "more than 10000000 values in array items that take no bytes",
      );
      assertThrows(() => claimEmptyValues(4, values, 7), RangeError, "than 7 ");
    }
  });
});
