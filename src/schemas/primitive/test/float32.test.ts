import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { longToFloat32, shortenFloat32 } from "../float32.ts";

describe("longToFloat32", () => {
  // The results are those of a cast from int64_t to float in C++.
  const cases: [string, bigint, number][] = [
    ["a small long", 5n, 5],
    ["a small negative long", -5n, -5],
    ["the first long that is not a float", 16777217n, 16777216],
    ["a long in the middle of two floats", 2n ** 60n + 2n ** 36n, 2 ** 60],
    [
      "a long just above the middle",
      2n ** 60n + 2n ** 36n + 1n,
      2 ** 60 + 2 ** 37,
    ],
    [
      "a negative long just below the middle",
      -(2n ** 60n + 2n ** 36n + 1n),
      -(2 ** 60 + 2 ** 37),
    ],
    [
      "a long just below the middle",
      2n ** 60n + 3n * 2n ** 36n - 1n,
      2 ** 60 + 2 ** 37,
    ],
    ["the largest long", 2n ** 63n - 1n, 2 ** 63],
    ["the smallest long", -(2n ** 63n), -(2 ** 63)],
  ];
  for (const [name, value, expected] of cases) {
    it(`rounds ${name}`, () => {
      assertEquals(longToFloat32(value), expected);
    });
  }
});

describe("shortenFloat32", () => {
  const cases: [string, number, number][] = [
    ["a short fraction", 0.1, 0.1],
    ["a fraction that needs nine digits", 10.0029955, 10.0029955],
    ["a very small number", 1e-45, 1e-45],
    ["a very large number", 1e20, 1e20],
    ["a negative fraction", -2.7, -2.7],
    ["a large integer with one digit", 1e11, 1e11],
    ["a negative large integer", -1e15, -1e15],
    ["a large integer with six digits", 123456e8, 123456e8],
    ["an integer that needs more than six digits", 2147483648, 2147483648],
    ["zero", 0, 0],
    ["negative zero", -0, -0],
  ];
  for (const [name, value, expected] of cases) {
    it(`gives ${name}`, () => {
      assertEquals(shortenFloat32(Math.fround(value)), expected);
    });
  }

  it("gives a number that rounds to the same float", () => {
    const bits = new DataView(new ArrayBuffer(4));
    for (let i = 1; i < 0x7f800000; i += 1_000_003) {
      bits.setUint32(0, i);
      const value = bits.getFloat32(0);
      assertEquals(Math.fround(shortenFloat32(value)), value);
    }
  });
});
