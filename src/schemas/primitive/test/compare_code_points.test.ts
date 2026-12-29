import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { compareUint8Arrays } from "../../../serialization/compare_bytes.ts";
import { compareCodePoints } from "../compare_code_points.ts";

describe("compareCodePoints", () => {
  const ordered: [string, string, string][] = [
    ["letters", "a", "b"],
    ["a string and a longer one", "a", "ab"],
    ["the empty string and another", "", "a"],
    ["U+FFFF and U+10000", "\uffff", "\u{10000}"],
    ["U+D7FF and U+10000", "\ud7ff", "\u{10000}"],
    ["two characters with other high surrogates", "\u{10000}", "\u{10400}"],
    ["two characters with other low surrogates", "\u{10000}", "\u{10001}"],
  ];
  for (const [name, first, second] of ordered) {
    it(`puts ${name} in that order`, () => {
      assertEquals(compareCodePoints(first, second), -1);
    });

    it(`puts ${name} in that order when swapped`, () => {
      assertEquals(compareCodePoints(second, first), 1);
    });
  }

  it("gives 0 for equal strings", () => {
    assertEquals(compareCodePoints("a\u{10000}", "a\u{10000}"), 0);
  });

  it("gives the order of the UTF-8 bytes", () => {
    const characters = ["a", "\u00e9", "\ud7ff", "\ue000", "\uffff"]
      .concat("\u{10000}", "\u{10001}", "\u{10ffff}");
    const strings = characters.flatMap((first) =>
      ["", ...characters].map((second) => first + second)
    );
    const encoder = new TextEncoder();
    for (const a of strings) {
      for (const b of strings) {
        assertEquals(
          compareCodePoints(a, b),
          compareUint8Arrays(encoder.encode(a), encoder.encode(b)),
        );
      }
    }
  });
});
