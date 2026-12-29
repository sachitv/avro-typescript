import { assertEquals, assertLess, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { Buffer } from "node:buffer";
import { constants, deflateRawSync, inflateRawSync } from "node:zlib";
import { inflate } from "../inflate.ts";
import {
  randomBytes,
  randomText,
  SAMPLES,
  seededRandom,
} from "./deflate_samples.ts";

/** Packs bits, given in the order in which they are stored. */
function pack(...bits: string[]): Uint8Array {
  const all = bits.join("");
  return Uint8Array.from(
    { length: Math.ceil(all.length / 8) },
    (_, i) => {
      const byte = all.slice(i * 8, i * 8 + 8).padEnd(8, "0");
      return parseInt(byte.split("").reverse().join(""), 2);
    },
  );
}

/** A number of `count` bits, which is stored with its lowest bit first. */
function number(value: number, count: number): string {
  return value.toString(2).padStart(count, "0").split("").reverse().join("");
}

const FINAL = "1";
const STORED = number(0, 2);
const FIXED = number(1, 2);
const DYNAMIC = number(2, 2);

/**
 * The start of a final dynamic block. `codeLengths` are the lengths of the
 * codes of 16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15.
 */
function dynamicBlock(...codeLengths: number[]): string {
  return FINAL + DYNAMIC + number(0, 5) + number(0, 5) +
    number(codeLengths.length - 4, 4) +
    codeLengths.map((length) => number(length, 3)).join("");
}

/** Codes of four bits for the code lengths 1 to 15, and 18 for many zeros. */
const FOUR_BIT_CODES = number(15, 4) +
  [0, 0, 4, 0, ...new Array(15).fill(4)].map((n) => number(n, 3)).join("");

/** Code lengths, written with these codes. */
function codeLengths(...lengths: number[]): string {
  return lengths.map((length) => (length - 1).toString(2).padStart(4, "0"))
    .join("");
}

/** Between 11 and 138 unused symbols, written with these codes. */
function unused(count: number): string {
  return "1111" + number(count - 11, 7);
}

const ONE_TO_FIFTEEN = Array.from({ length: 15 }, (_, i) => i + 1);

/**
 * The start of a final dynamic block with codes of every length up to 15 bits:
 * 0 for "a", 10 for "b", 110 for "c" and so on up to "o", which has 15 bits, as
 * has the end of the block. The 16 distances have such codes too.
 */
function longCodesBlock(): string {
  return FINAL + DYNAMIC + number(0, 5) + number(15, 5) + FOUR_BIT_CODES +
    unused(97) + codeLengths(...ONE_TO_FIFTEEN) +
    unused(127) + unused(17) + codeLengths(15) +
    codeLengths(...ONE_TO_FIFTEEN, 15);
}

/** The code of `bits` bits in a block that starts as above. */
function longCode(bits: number): string {
  return "0".padStart(bits, "1");
}

const LONG_END_OF_BLOCK = "1".repeat(15);

/** The shortest of a few runs, as the others can be held up by something else. */
function shortestTime(run: () => void): number {
  const times = Array.from({ length: 4 }, () => {
    const start = performance.now();
    run();
    return performance.now() - start;
  });
  return Math.min(...times);
}

describe("inflate", () => {
  describe("decompresses what zlib made", () => {
    for (const [name, data] of Object.entries(SAMPLES)) {
      it(`from ${name}`, () => {
        assertEquals(inflate(deflateRawSync(data)), data);
      });
    }

    it("with stored blocks", () => {
      const data = randomText(150_000, 5);
      assertEquals(inflate(deflateRawSync(data, { level: 0 })), data);
    });

    it("with fixed codes", () => {
      const data = randomText(20_000, 6);
      const compressed = deflateRawSync(data, { strategy: constants.Z_FIXED });
      assertEquals(inflate(compressed), data);
    });

    it("with many small blocks", () => {
      const data = randomText(20_000, 7);
      const compressed = deflateRawSync(data, { memLevel: 1 });
      assertEquals(inflate(compressed), data);
    });
  });

  it("reads a block of each type in a row", () => {
    const compressed = pack(
      "0" + FIXED + "10010001" + "0000000", // "a"
      "0" + STORED + "000", // up to the end of the byte
      number(1, 16) + number(0xfffe, 16) + number(98, 8), // "b"
      FINAL + FIXED + "10010011" + "0000000", // "c"
    );
    assertEquals(inflate(compressed), new TextEncoder().encode("abc"));
  });

  it("reads a dynamic block without distance codes", () => {
    // The codes are 0 for the length 1, 10 for the length 0, and 11 for zeros.
    const lengths = [0, 0, 2, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    const compressed = pack(
      dynamicBlock(...lengths),
      "11" + number(97 - 11, 7) + "0", // a code for "a"
      "11" + number(138 - 11, 7) + "11" + number(20 - 11, 7) + "0", // and 256
      "10", // none for the only distance
      "0" + "0" + "1", // "aa"
    );
    assertEquals(inflate(compressed), new TextEncoder().encode("aa"));
  });

  it("reads very many empty blocks quickly", () => {
    // Four blocks with fixed codes take five bytes. Making the tables of the
    // codes for each block would take about ten seconds.
    const block = "0" + "10" + "0000000";
    const fourBlocks = pack(block, block, block, block);
    const last = pack(FINAL + "10" + "0000000");
    const input = new Uint8Array(1_000_000 + last.length);
    for (let i = 0; i < 1_000_000; i += fourBlocks.length) {
      input.set(fourBlocks, i);
    }
    input.set(last, 1_000_000);

    const start = performance.now();
    assertEquals(inflate(input), new Uint8Array(0));
    assertLess(performance.now() - start, 5000);
  });

  it("reads very many small dynamic blocks quickly", () => {
    // Compared with zlib, as computers differ. The limit is for a run that
    // measures coverage, as CI does: this takes about 30 times as long as zlib
    // there, and 500 times with tables for all values of 15 bits.
    const block = "0" + longCodesBlock().slice(1) + LONG_END_OF_BLOCK;
    const eightBlocks = pack(block.repeat(8));
    const last = pack(FINAL + FIXED + "0000000");
    const size = eightBlocks.length * Math.ceil(500_000 / eightBlocks.length);
    const input = new Uint8Array(size + last.length);
    for (let i = 0; i < size; i += eightBlocks.length) {
      input.set(eightBlocks, i);
    }
    input.set(last, size);

    assertEquals(inflate(input), new Uint8Array(0));
    const time = shortestTime(() => inflate(input));
    assertLess(time, 120 * shortestTime(() => inflateRawSync(input)));
  });

  describe("reads a code of", () => {
    for (let bits = 1; bits <= 15; bits++) {
      it(`${bits} bits`, () => {
        const compressed = pack(
          longCodesBlock(),
          longCode(bits),
          LONG_END_OF_BLOCK,
        );
        const data = Uint8Array.of(96 + bits);
        assertEquals(inflate(compressed), data);
        // zlib agrees.
        assertEquals(new Uint8Array(inflateRawSync(compressed)), data);
      });
    }

    it("15 bits for a distance", () => {
      // The symbol 14 has 15 bits, and is the distance 129 with 6 more bits.
      const compressed = pack(
        FINAL + DYNAMIC + number(1, 5) + number(15, 5) + FOUR_BIT_CODES,
        // 1 bit for "a", 2 bits for the end and for the length 3.
        unused(97) + codeLengths(1) + unused(138) + unused(20),
        codeLengths(2, 2),
        codeLengths(...ONE_TO_FIFTEEN, 15),
        "0".repeat(129),
        "11" + longCode(15) + number(0, 6),
        "10",
      );
      const data = new Uint8Array(132).fill(97);
      assertEquals(inflate(compressed), data);
      assertEquals(new Uint8Array(inflateRawSync(compressed)), data);
    });
  });

  it("does not change its input", () => {
    const compressed = deflateRawSync(randomText(1000, 8));
    const before = compressed.slice();
    inflate(compressed);
    assertEquals(compressed, before);
  });

  it("reads a view of a larger buffer", () => {
    const compressed = deflateRawSync("some text");
    const larger = new Uint8Array(compressed.length + 20).fill(255);
    larger.set(compressed, 10);
    const view = larger.subarray(10, 10 + compressed.length);
    assertEquals(inflate(view), new TextEncoder().encode("some text"));
  });

  describe("ignores bytes after the final block", () => {
    const streams: Record<string, Uint8Array> = {
      "stored": deflateRawSync("some text", { level: 0 }),
      "fixed": deflateRawSync("some text"),
      "dynamic": deflateRawSync(randomText(5000, 9)),
    };
    for (const [name, compressed] of Object.entries(streams)) {
      it(`when that is ${name}`, () => {
        const longer = new Uint8Array(compressed.length + 5).fill(255);
        longer.set(compressed);
        assertEquals(inflate(longer), inflate(compressed));
      });
    }
  });

  describe("refuses invalid data", () => {
    const cases: [name: string, compressed: Uint8Array, reason: string][] = [
      ["the block type 3", pack(FINAL, number(3, 2)), "unknown block type"],
      [
        "a stored block with a length that does not match its complement",
        pack(FINAL + STORED + "00000", number(1, 16), number(1, 16)),
        "wrong length of a stored block",
      ],
      [
        "a stored block that is longer than the input",
        pack(FINAL + STORED + "00000", number(1, 16), number(0xfffe, 16)),
        "it ends early",
      ],
      [
        "more than 286 literal and length symbols",
        pack(FINAL, DYNAMIC, number(30, 5), number(0, 5), number(0, 4)),
        "too many symbols",
      ],
      [
        "more than 30 distance symbols",
        pack(FINAL, DYNAMIC, number(0, 5), number(30, 5), number(0, 4)),
        "too many symbols",
      ],
      [
        "more codes than their lengths allow",
        pack(dynamicBlock(1, 1, 1, 0)),
        "too many codes of one length",
      ],
      [
        "fewer codes than their lengths allow",
        pack(dynamicBlock(2, 2, 2, 0)),
        "incomplete set of codes",
      ],
      [
        "a long code that is cut off",
        // The last whole byte ends inside the code of 15 bits.
        pack(longCodesBlock(), longCode(15)).slice(0, -1),
        "it ends early",
      ],
      [
        "a code that stands for nothing",
        pack(dynamicBlock(0, 0, 1, 0), "1"),
        "unknown code",
      ],
      [
        "a repeated code length without one before it",
        pack(dynamicBlock(1, 0, 0, 1), "1", number(0, 2)),
        "no code length to repeat",
      ],
      [
        "more code lengths than there are symbols",
        pack(
          dynamicBlock(0, 0, 1, 1),
          "1" + number(127, 7),
          "1" + number(127, 7),
        ),
        "too many code lengths",
      ],
      [
        "a block that cannot end",
        pack(
          dynamicBlock(0, 0, 1, 1),
          "1" + number(138 - 11, 7),
          "1" + number(120 - 11, 7),
        ),
        "no code for the end of the block",
      ],
      [
        "the length symbol 286",
        pack(FINAL, FIXED, "11000110"),
        "unknown length",
      ],
      [
        "the distance symbol 30",
        pack(FINAL, FIXED, "0000001", "11110"),
        "unknown distance",
      ],
      [
        "a distance to before the start of the output",
        pack(FINAL, FIXED, "10010001", "0000001", "00001"),
        "a distance goes back to before the start",
      ],
    ];
    for (const [name, compressed, reason] of cases) {
      it(name, () => {
        assertThrows(
          () => inflate(compressed),
          Error,
          `Invalid deflate data: ${reason}`,
        );
        // zlib agrees.
        assertThrows(() => inflateRawSync(compressed));
      });
    }
  });

  describe("refuses data that is cut at any byte", () => {
    const streams: Record<string, Uint8Array> = {
      "stored": deflateRawSync(randomBytes(300, 10), { level: 0 }),
      "fixed": deflateRawSync("some text and some more text"),
      "dynamic": deflateRawSync(randomText(3000, 11)),
    };
    for (const [name, compressed] of Object.entries(streams)) {
      it(`in a ${name} block`, () => {
        for (let length = 0; length < compressed.length; length++) {
          assertThrows(
            () => inflate(compressed.subarray(0, length)),
            Error,
            "Invalid deflate data",
          );
        }
      });
    }
  });

  it("gives the same as zlib for data with random changes", () => {
    function outcome(decompress: () => Uint8Array): string {
      try {
        return Buffer.from(decompress()).toString("hex");
      } catch {
        return "refused";
      }
    }

    const random = seededRandom(12);
    const compressed = deflateRawSync(randomText(600, 12));
    for (let i = 0; i < 2000; i++) {
      const changed = compressed.slice();
      changed[Math.floor(random() * changed.length)] = random() * 256;
      assertEquals(
        outcome(() => inflate(changed)),
        outcome(() => inflateRawSync(changed)),
      );
    }
  });
});
