import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { stub } from "@std/testing/mock";
import { Buffer } from "node:buffer";
import process from "node:process";

import {
  decode,
  decodeUtf8Range,
  decodeWithFastPath,
  encode,
  lookUpUtf8Slice,
  utf8ByteLength,
} from "../text_encoding.ts";

describe("text encoding helpers", () => {
  it("encode converts string to Uint8Array", () => {
    const bytes = encode("abc");
    expect(Array.from(bytes)).toEqual([97, 98, 99]);
  });

  it("decode converts Uint8Array to string", () => {
    const str = decode(new Uint8Array([0x68, 0x69]));
    expect(str).toBe("hi");
  });

  describe("utf8ByteLength", () => {
    it("counts ASCII as one byte per code unit", () => {
      expect(utf8ByteLength("abc")).toBe(3);
    });

    it("counts 2-byte UTF-8 characters", () => {
      expect(utf8ByteLength("\u00e9")).toBe(2);
      expect(utf8ByteLength("\u00e9".repeat(40))).toBe(80);
    });

    it("counts 3-byte UTF-8 characters", () => {
      expect(utf8ByteLength("\u20ac")).toBe(3); // €
      expect(utf8ByteLength("\u2603")).toBe(3); // ☃
    });

    it("counts surrogate pairs as 4 bytes", () => {
      expect(utf8ByteLength("\ud83d\ude80")).toBe(4); // 🚀
      expect(utf8ByteLength("a\ud83d\ude80b")).toBe(6);
    });

    it("treats unpaired high surrogate as U+FFFD (3 bytes)", () => {
      const value = "\ud800";
      expect(utf8ByteLength(value)).toBe(3);
      expect(utf8ByteLength(value.repeat(40))).toBe(120);
    });

    it("treats unpaired low surrogate as U+FFFD (3 bytes)", () => {
      const value = "\udc00";
      expect(utf8ByteLength(value)).toBe(3);
    });

    it("treats unmatched high surrogate followed by normal char as U+FFFD", () => {
      // Not a valid pair since 'a' isn't a low surrogate.
      expect(utf8ByteLength("\ud800a")).toBe(4);
    });

    it("matches TextEncoder output length", () => {
      const input = "a\u00e9\u20ac\ud83d\ude80";
      expect(utf8ByteLength(input)).toBe(encode(input).length);
    });
  });

  describe("decodeWithFastPath", () => {
    it("decodes empty array", () => {
      expect(decodeWithFastPath(new Uint8Array([]))).toBe("");
    });

    it("decodes short ASCII string via fast path", () => {
      const bytes = new Uint8Array([104, 101, 108, 108, 111]);
      expect(decodeWithFastPath(bytes)).toBe("hello");
    });

    it("decodes ASCII string exactly 8 bytes (single chunk)", () => {
      const bytes = encode("abcdefgh");
      expect(decodeWithFastPath(bytes)).toBe("abcdefgh");
    });

    it("decodes ASCII string with remainder after 8-byte chunks", () => {
      const bytes = encode("abcdefghijk");
      expect(decodeWithFastPath(bytes)).toBe("abcdefghijk");
    });

    it("decodes ASCII string exactly 48 bytes (threshold boundary)", () => {
      const input = "a".repeat(48);
      const bytes = encode(input);
      expect(decodeWithFastPath(bytes)).toBe(input);
    });

    it("falls back to TextDecoder for strings over 48 bytes", () => {
      const input = "a".repeat(49);
      const bytes = encode(input);
      expect(decodeWithFastPath(bytes)).toBe(input);
    });

    it("falls back to TextDecoder for non-ASCII in small string", () => {
      const bytes = encode("café");
      expect(decodeWithFastPath(bytes)).toBe("café");
    });

    it("falls back to TextDecoder for multi-byte UTF-8 characters", () => {
      const bytes = encode("\u20ac");
      expect(decodeWithFastPath(bytes)).toBe("€");
    });

    it("falls back to TextDecoder for emoji (4-byte UTF-8)", () => {
      const bytes = encode("\ud83d\ude80");
      expect(decodeWithFastPath(bytes)).toBe("🚀");
    });

    it("matches decode output for various inputs", () => {
      const inputs = [
        "",
        "a",
        "hello",
        "12345678",
        "123456789012345678901234567890ab",
        "123456789012345678901234567890abc",
        "héllo",
        "日本語",
        "\ud83d\ude00\ud83d\ude01",
      ];
      for (const input of inputs) {
        const bytes = encode(input);
        expect(decodeWithFastPath(bytes)).toBe(decode(bytes));
      }
    });
  });

  describe("lookUpUtf8Slice", () => {
    const returning = (module: unknown) =>
      stub(process, "getBuiltinModule", () => module as never);

    it("finds the decoder of the runtime", () => {
      const { utf8Slice } = Buffer.prototype as unknown as {
        utf8Slice: unknown;
      };
      expect(typeof utf8Slice).toBe("function");
      expect(lookUpUtf8Slice()).toBe(utf8Slice);
    });

    it("finds nothing in a runtime without node:buffer", () => {
      using _ = returning(undefined);
      expect(lookUpUtf8Slice()).toBe(undefined);
    });

    it("finds nothing when node:buffer has no Buffer or utf8Slice", () => {
      for (
        const module of [
          null,
          {},
          { Buffer: {} },
          { Buffer: { prototype: null } },
          { Buffer: { prototype: {} } },
          { Buffer: { prototype: { utf8Slice: "not a function" } } },
        ]
      ) {
        using _ = returning(module);
        expect(lookUpUtf8Slice()).toBe(undefined);
      }
    });

    it("finds nothing when looking it up throws", () => {
      using _ = stub(process, "getBuiltinModule", () => {
        throw new Error("not implemented");
      });
      expect(lookUpUtf8Slice()).toBe(undefined);
    });

    it("finds nothing when utf8Slice does something else", () => {
      const dropsMark = new TextDecoder();
      const keepsMark = new TextDecoder("utf-8", { ignoreBOM: true });
      for (
        const utf8Slice of [
          () => "",
          () => {
            throw new TypeError("argument must be a buffer");
          },
          function (this: Uint8Array, start: number, end: number) {
            return dropsMark.decode(this.subarray(start, end));
          },
          // Right for valid data, but leaves out invalid bytes.
          function (this: Uint8Array, start: number, end: number) {
            return keepsMark.decode(this.subarray(start, end))
              .replaceAll("\ufffd", "");
          },
          // Ignores where to end.
          function (this: Uint8Array, start: number) {
            return keepsMark.decode(this.subarray(start));
          },
        ]
      ) {
        using _ = returning({ Buffer: { prototype: { utf8Slice } } });
        expect(lookUpUtf8Slice()).toBe(undefined);
      }
    });
  });

  for (
    const { name, find } of [
      { name: "with utf8Slice", find: lookUpUtf8Slice },
      { name: "without utf8Slice", find: () => undefined },
    ]
  ) {
    describe(`decodeUtf8Range ${name}`, () => {
      const reference = new TextDecoder("utf-8", { ignoreBOM: true });

      /** Decodes `payload` out of the middle of a view that starts at 3. */
      function expectSameAsTextDecoder(payload: Uint8Array): void {
        // The bytes around it would continue a character, or start one.
        const bytes = new Uint8Array(payload.length + 7).fill(0xbf).subarray(3);
        bytes.set(payload, 2);
        bytes[1] = 0xe2;
        const end = 2 + payload.length;
        expect(decodeUtf8Range(bytes, 2, end, find))
          .toBe(reference.decode(payload));
      }

      it("decodes text of all lengths around the limits", () => {
        for (const unit of ["a", "é", "€", "🚀"]) {
          const atUpperLimit = 256 / encode(unit).length;
          for (
            const length of [
              ...Array.from({ length: 71 }, (_, i) => i),
              ...[-2, -1, 0, 1, 2].map((more) => atUpperLimit + more),
            ]
          ) {
            const bytes = encode(unit.repeat(length));
            expectSameAsTextDecoder(bytes);
            // One byte more, and so an odd number of bytes too.
            expectSameAsTextDecoder(encode("a" + unit.repeat(length)));
            // Cut off within a character.
            expectSameAsTextDecoder(bytes.subarray(0, length));
          }
        }
      });

      it("keeps a leading U+FEFF", () => {
        for (const text of ["\ufeffa", "\ufeff" + "a".repeat(30)]) {
          const bytes = encode(text);
          expectSameAsTextDecoder(bytes);
          expect(decodeUtf8Range(bytes, 0, bytes.length, find)).toBe(text);
        }
      });

      it("replaces invalid UTF-8 as TextDecoder does", () => {
        for (
          const invalid of [
            [0xff],
            [0x80],
            [0xc0, 0x80], // Overlong.
            [0xed, 0xa0, 0x80], // A lone surrogate.
            [0xed, 0xa0, 0xbd, 0xed, 0xb8, 0x80], // A surrogate pair.
            [0xe2, 0x82], // Cut off.
            [0xf0, 0x9f, 0x98],
            [0xf4, 0x90, 0x80, 0x80], // Above U+10FFFF.
          ]
        ) {
          for (const before of [0, 5, 14, 15, 16, 60]) {
            for (const after of [0, 1, 20]) {
              expectSameAsTextDecoder(
                new Uint8Array([
                  ...encode("a".repeat(before)),
                  ...invalid,
                  ...encode("b".repeat(after)),
                ]),
              );
            }
          }
        }
      });

      it("only decodes the bytes there are", () => {
        const text = "é".repeat(20);
        const bytes = encode(text);
        expect(decodeUtf8Range(bytes, 0, 1000, find)).toBe(text);
        expect(decodeUtf8Range(bytes, -5, 40, find)).toBe(text);
        expect(decodeUtf8Range(bytes, 40, 1000, find)).toBe("");
      });
    });
  }

  describe("decodeUtf8Range", () => {
    it("uses the native decoder only for strings of medium length", () => {
      const decode = (text: string) => {
        const bytes = encode(text);
        return decodeUtf8Range(bytes, 0, bytes.length, () => () => "native");
      };
      for (const length of [1, 16, 17, 24, 257, 5000]) {
        expect(decode("a".repeat(length))).toBe("a".repeat(length));
      }
      for (const length of [25, 48, 49, 256]) {
        expect(decode("a".repeat(length))).toBe("native");
      }
      // Two bytes each.
      for (const length of [1, 8, 129, 2500]) {
        expect(decode("é".repeat(length))).toBe("é".repeat(length));
      }
      for (const length of [9, 24, 128]) {
        expect(decode("é".repeat(length))).toBe("native");
      }
    });

    // Surround the encoded payload with sentinel bytes so an off-by-one range
    // would corrupt the decoded value.
    function withPadding(payload: Uint8Array): {
      bytes: Uint8Array;
      start: number;
      end: number;
    } {
      const bytes = new Uint8Array(payload.length + 4);
      bytes.fill(0xff);
      bytes.set(payload, 2);
      return { bytes, start: 2, end: 2 + payload.length };
    }

    it("decodes an empty range", () => {
      const { bytes, start } = withPadding(new Uint8Array([]));
      expect(decodeUtf8Range(bytes, start, start)).toBe("");
    });

    it("decodes a short ASCII range mid-buffer via fast path", () => {
      const { bytes, start, end } = withPadding(encode("hello"));
      expect(decodeUtf8Range(bytes, start, end)).toBe("hello");
    });

    it("decodes an ASCII range spanning full 8-byte chunks", () => {
      const { bytes, start, end } = withPadding(encode("abcdefghijklmnop"));
      expect(decodeUtf8Range(bytes, start, end)).toBe("abcdefghijklmnop");
    });

    it("decodes an ASCII range with remainder after 8-byte chunks", () => {
      const { bytes, start, end } = withPadding(encode("abcdefghijk"));
      expect(decodeUtf8Range(bytes, start, end)).toBe("abcdefghijk");
    });

    it("falls back to TextDecoder for a non-ASCII range mid-buffer", () => {
      const { bytes, start, end } = withPadding(encode("café"));
      expect(decodeUtf8Range(bytes, start, end)).toBe("café");
    });

    it("falls back to TextDecoder for a large ASCII range mid-buffer", () => {
      const input = "a".repeat(64);
      const { bytes, start, end } = withPadding(encode(input));
      expect(decodeUtf8Range(bytes, start, end)).toBe(input);
    });

    it("decodes a full-buffer non-ASCII range without slicing", () => {
      const bytes = encode("日本語");
      expect(decodeUtf8Range(bytes, 0, bytes.length)).toBe("日本語");
    });

    it("matches decodeWithFastPath on equivalent full ranges", () => {
      const inputs = ["", "a", "hello", "héllo", "a".repeat(33), "🚀"];
      for (const input of inputs) {
        const bytes = encode(input);
        expect(decodeUtf8Range(bytes, 0, bytes.length)).toBe(
          decodeWithFastPath(bytes),
        );
      }
    });

    it("decodes every ASCII length 0-40 (all chunk/remainder combinations)", () => {
      const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMN";
      for (let len = 0; len <= 40; len++) {
        const input = alphabet.slice(0, len);
        const { bytes, start, end } = withPadding(encode(input));
        expect(decodeUtf8Range(bytes, start, end)).toBe(input);
      }
    });

    it("clamps an end past the buffer instead of fabricating NUL bytes", () => {
      const bytes = encode("hello");
      const result = decodeUtf8Range(bytes, 0, bytes.length + 10);
      expect(result).toBe("hello");
      expect(result).not.toContain("\u0000");
    });

    it("clamps a negative start to zero", () => {
      const bytes = encode("hi");
      expect(decodeUtf8Range(bytes, -3, bytes.length)).toBe("hi");
    });

    it("returns empty string for an inverted range", () => {
      const bytes = encode("hello");
      expect(decodeUtf8Range(bytes, 4, 2)).toBe("");
    });

    it("matches subarray-based decoding for out-of-bounds ranges", () => {
      // Note: negative starts are clamped to 0 rather than given subarray's
      // from-the-end meaning; tap callers only ever pass non-negative starts.
      const bytes = encode("truncated input");
      for (const [start, end] of [[0, 100], [5, 999], [10, 3]]) {
        expect(decodeUtf8Range(bytes, start!, end!)).toBe(
          decode(bytes.subarray(start!, end!)),
        );
      }
    });
  });
});
