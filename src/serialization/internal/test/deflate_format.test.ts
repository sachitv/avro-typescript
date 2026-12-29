import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  assignCodes,
  countLengths,
  DISTANCE_BASES,
  DISTANCE_EXTRA_BITS,
  FIXED_DISTANCE_LENGTHS,
  FIXED_LITERAL_LENGTHS,
  LENGTH_BASES,
  LENGTH_EXTRA_BITS,
} from "../deflate_format.ts";

/** The codes as RFC 1951 writes them: the first bit first. */
function codesAsText(lengths: Uint8Array): string[] {
  return Array.from(
    assignCodes(lengths),
    (code, symbol) =>
      code.toString(2).padStart(lengths[symbol]!, "0").split("").reverse()
        .join(""),
  );
}

describe("countLengths", () => {
  it("counts the codes of each length, without the unused symbols", () => {
    const counts = countLengths(Uint8Array.of(3, 0, 15, 3, 0, 1));
    assertEquals(
      counts,
      Uint16Array.of(0, 1, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1),
    );
  });
});

describe("assignCodes", () => {
  it("gives the codes of the example in section 3.2.2 of RFC 1951", () => {
    assertEquals(codesAsText(Uint8Array.of(3, 3, 3, 3, 3, 2, 4, 4)), [
      "010",
      "011",
      "100",
      "101",
      "110",
      "00",
      "1110",
      "1111",
    ]);
  });

  it("leaves out symbols with a length of zero", () => {
    assertEquals(
      assignCodes(Uint8Array.of(0, 1, 0, 1)),
      Uint16Array.of(0, 0, 0, 1),
    );
  });

  // The table in section 3.2.6 of RFC 1951.
  const fixedCodes: [symbol: number, code: string][] = [
    [0, "00110000"],
    [143, "10111111"],
    [144, "110010000"],
    [255, "111111111"],
    [256, "0000000"],
    [279, "0010111"],
    [280, "11000000"],
    [287, "11000111"],
  ];
  for (const [symbol, code] of fixedCodes) {
    it(`gives symbol ${symbol} the fixed code ${code}`, () => {
      assertEquals(codesAsText(FIXED_LITERAL_LENGTHS)[symbol], code);
    });
  }

  it("gives the distances fixed codes of five bits", () => {
    assertEquals(codesAsText(FIXED_DISTANCE_LENGTHS)[30], "11110");
  });
});

describe("the tables of RFC 1951", () => {
  it("have no gap between the lengths, up to the last, 258", () => {
    // The last length has a symbol of its own, although the one before it could
    // have stood for it too.
    for (let i = 0; i < LENGTH_BASES.length - 2; i++) {
      assertEquals(
        LENGTH_BASES[i + 1],
        LENGTH_BASES[i]! + (1 << LENGTH_EXTRA_BITS[i]!),
      );
    }
    assertEquals(LENGTH_BASES.at(-1), 258);
    assertEquals(LENGTH_EXTRA_BITS.length, LENGTH_BASES.length);
  });

  it("have no gap between the distances, up to 32768", () => {
    for (let i = 0; i < DISTANCE_BASES.length - 1; i++) {
      assertEquals(
        DISTANCE_BASES[i + 1],
        DISTANCE_BASES[i]! + (1 << DISTANCE_EXTRA_BITS[i]!),
      );
    }
    assertEquals(
      DISTANCE_BASES.at(-1)! + (1 << DISTANCE_EXTRA_BITS.at(-1)!) - 1,
      32768,
    );
    assertEquals(DISTANCE_EXTRA_BITS.length, DISTANCE_BASES.length);
  });
});
