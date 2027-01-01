import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { isPlainObject } from "../is_plain_object.ts";

describe("isPlainObject", () => {
  it("accepts objects, with or without a prototype or class", () => {
    for (
      const value of [{}, { a: 1 }, Object.create(null), new Map(), new Date()]
    ) {
      assertEquals(isPlainObject(value), true);
    }
  });

  it("refuses null, arrays, functions and primitives", () => {
    for (
      const value of [null, undefined, [], [1], () => {}, 1, 1n, "a", true]
    ) {
      assertEquals(isPlainObject(value), false);
    }
  });
});
