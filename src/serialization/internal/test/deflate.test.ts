import { assertEquals, assertGreater, assertLess } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { inflateRawSync } from "node:zlib";
import { deflate } from "../deflate.ts";
import { inflate } from "../inflate.ts";
import {
  randomBytes,
  randomText,
  repeatedAt,
  SAMPLES,
} from "./deflate_samples.ts";

describe("deflate", () => {
  for (const [name, data] of Object.entries(SAMPLES)) {
    it(`makes data that zlib reads from ${name}`, () => {
      assertEquals(new Uint8Array(inflateRawSync(deflate(data))), data);
    });

    it(`makes data that inflate reads from ${name}`, () => {
      const compressed = deflate(data);
      assertEquals(inflate(compressed), data);
    });
  }

  it("makes text less than half as large", () => {
    const data = randomText(20_000, 1);
    assertLess(deflate(data).length, data.length / 2);
  });

  it("stores incompressible data, with 5 bytes more for each block", () => {
    const data = randomBytes(65535 * 2, 1);
    assertEquals(deflate(data).length, data.length + 2 * 5);
  });

  it("compresses the text around incompressible data", () => {
    const text = randomText(65535, 1);
    const data = new Uint8Array([...text, ...randomBytes(65535, 1), ...text]);
    assertLess(deflate(data).length, 65535 + 2 * 65535 / 2);
  });

  it("uses one match for 258 equal bytes after the first", () => {
    // 3 bits for the head, 8 for "a", 8 and 5 for the match, 7 for the end.
    assertEquals(deflate(new Uint8Array(259).fill(97)).length, 4);
  });

  it("finds a match at the distance 32768, but none further away", () => {
    const { length } = deflate(repeatedAt(32768));
    assertGreater(deflate(repeatedAt(32769)).length, length + 250);
  });

  it("does not change its input", () => {
    const data = randomText(1000, 1);
    deflate(data);
    assertEquals(data, randomText(1000, 1));
  });

  it("reads a view of a larger buffer", () => {
    const larger = randomText(1000, 1);
    const view = larger.subarray(100, 200);
    assertEquals(new Uint8Array(inflateRawSync(deflate(view))), view);
  });

  it("limits the search in long runs that are not quite the same", () => {
    // Without the limit, this takes more than ten seconds: each run is compared
    // with one at every place in the window, and none is as long as a match can
    // be. With it, it takes well under a second.
    const data = randomBytes(1_000_000, 1);
    for (let start = 0; start < data.length; start += 201) {
      data.fill(0, start, start + 200);
    }
    const start = performance.now();
    const compressed = deflate(data);
    assertLess(performance.now() - start, 5000);
    assertEquals(inflate(compressed), data);
  });
});
