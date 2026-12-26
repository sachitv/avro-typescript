import { describe, it } from "@std/testing/bdd";
import { expect } from "@std/expect";
import { assertThrows } from "@std/assert";
import { DirectSyncWritableTap } from "../direct_writable_tap_sync.ts";
import { SyncWritableTap, type SyncWritableTapLike } from "../tap_sync.ts";

type Write = (tap: SyncWritableTapLike) => void;

/** The bytes a new `DirectSyncWritableTap` holds after `write`. */
function directBytes(write: Write): Uint8Array {
  const tap = new DirectSyncWritableTap();
  write(tap);
  return tap.toUint8Array();
}

/** The bytes `SyncWritableTap` writes, which the parity tests compare with. */
function referenceBytes(write: Write): Uint8Array {
  const buffer = new ArrayBuffer(100_000);
  const tap = new SyncWritableTap(buffer);
  write(tap);
  return new Uint8Array(buffer, 0, tap.getPos());
}

/** A tap whose array is full, so that the next write has to grow it. */
function fullTap(): DirectSyncWritableTap {
  const tap = new DirectSyncWritableTap();
  tap.writeFixed(new Uint8Array(tap.capacity).fill(7));
  return tap;
}

/** Checks that `write` on a full tap keeps the old bytes and adds its own. */
function expectGrowsFor(write: Write): void {
  const tap = fullTap();
  const before = tap.toUint8Array();
  write(tap);
  expect(tap.capacity).toBeGreaterThan(before.length);
  expect(tap.toUint8Array()).toEqual(
    new Uint8Array([...before, ...referenceBytes(write)]),
  );
}

/** The bytes 0, 1, 2, … up to `size` of them. */
function countingBytes(size: number): Uint8Array {
  return Uint8Array.from({ length: size }, (_, i) => i);
}

describe("DirectSyncWritableTap", () => {
  describe("construction", () => {
    it("starts empty", () => {
      const tap = new DirectSyncWritableTap();
      expect(tap.length).toBe(0);
      expect(tap.toUint8Array()).toEqual(new Uint8Array(0));
    });

    it("isValid returns true", () => {
      const tap = new DirectSyncWritableTap();
      expect(tap.isValid()).toBe(true);
    });
  });

  describe("writeBoolean", () => {
    it("writes true as 1", () => {
      expect(directBytes((tap) => tap.writeBoolean(true)))
        .toEqual(new Uint8Array([1]));
    });

    it("writes false as 0", () => {
      expect(directBytes((tap) => tap.writeBoolean(false)))
        .toEqual(new Uint8Array([0]));
    });
  });

  describe("writeInt", () => {
    it("writes zero", () => {
      expect(directBytes((tap) => tap.writeInt(0)))
        .toEqual(new Uint8Array([0]));
    });

    it("writes a positive int", () => {
      expect(directBytes((tap) => tap.writeInt(1234567)))
        .toEqual(new Uint8Array([0x8e, 0xda, 0x96, 0x01]));
    });

    it("writes a negative int", () => {
      expect(directBytes((tap) => tap.writeInt(-1)))
        .toEqual(new Uint8Array([1]));
    });

    it("writes INT32_MAX", () => {
      expect(directBytes((tap) => tap.writeInt(2147483647)))
        .toEqual(new Uint8Array([0xfe, 0xff, 0xff, 0xff, 0x0f]));
    });

    it("writes INT32_MIN", () => {
      expect(directBytes((tap) => tap.writeInt(-2147483648)))
        .toEqual(new Uint8Array([0xff, 0xff, 0xff, 0xff, 0x0f]));
    });

    it("throws when the value is above INT32_MAX", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeInt(2147483648),
        RangeError,
        "out of range for Avro int",
      );
    });

    it("throws when the value is below INT32_MIN", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeInt(-2147483649),
        RangeError,
        "out of range for Avro int",
      );
    });

    it("throws when the value is not a whole number", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeInt(1.5),
        RangeError,
        "out of range for Avro int",
      );
    });

    it("throws when the value is NaN", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeInt(NaN),
        RangeError,
        "out of range for Avro int",
      );
    });

    it("throws when the value is not a number", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeInt("1" as unknown as number),
        RangeError,
        "out of range for Avro int",
      );
    });
  });

  describe("writeLong", () => {
    it("writes zero", () => {
      expect(directBytes((tap) => tap.writeLong(0n)))
        .toEqual(new Uint8Array([0]));
    });

    it("writes a positive long", () => {
      expect(directBytes((tap) => tap.writeLong(64n)))
        .toEqual(new Uint8Array([0x80, 0x01]));
    });

    it("writes a negative long", () => {
      expect(directBytes((tap) => tap.writeLong(-64n)))
        .toEqual(new Uint8Array([0x7f]));
    });

    it("writes INT64_MAX", () => {
      expect(directBytes((tap) => tap.writeLong(9223372036854775807n)))
        .toEqual(
          new Uint8Array([
            0xfe,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0x01,
          ]),
        );
    });

    it("writes INT64_MIN", () => {
      expect(directBytes((tap) => tap.writeLong(-9223372036854775808n)))
        .toEqual(
          new Uint8Array([
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0xff,
            0x01,
          ]),
        );
    });

    it("throws when the value is above INT64_MAX", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeLong(9223372036854775808n),
        RangeError,
        "out of range for Avro long",
      );
    });

    it("throws when the value is below INT64_MIN", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeLong(-9223372036854775809n),
        RangeError,
        "out of range for Avro long",
      );
    });

    it("throws when the value is not a bigint", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeLong(1 as unknown as bigint),
        TypeError,
        "must be a bigint, got number",
      );
    });
  });

  describe("writeFloat", () => {
    it("writes 4 little-endian bytes", () => {
      expect(directBytes((tap) => tap.writeFloat(-2.5)))
        .toEqual(new Uint8Array([0, 0, 0x20, 0xc0]));
    });
  });

  describe("writeDouble", () => {
    it("writes 8 little-endian bytes", () => {
      expect(directBytes((tap) => tap.writeDouble(-2.5)))
        .toEqual(new Uint8Array([0, 0, 0, 0, 0, 0, 0x04, 0xc0]));
    });
  });

  describe("writeFixed", () => {
    it("writes nothing for an empty array", () => {
      expect(directBytes((tap) => tap.writeFixed(new Uint8Array(0))))
        .toEqual(new Uint8Array(0));
    });

    it("writes the bytes without a prefix", () => {
      expect(directBytes((tap) => tap.writeFixed(new Uint8Array([1, 2, 3]))))
        .toEqual(new Uint8Array([1, 2, 3]));
    });

    // Up to 32 bytes are copied in a loop, and more with `Uint8Array.set`.
    it("writes the longest array that is copied in a loop", () => {
      const bytes = countingBytes(32);
      expect(directBytes((tap) => tap.writeFixed(bytes))).toEqual(bytes);
    });

    it("writes the shortest array that is copied in one go", () => {
      const bytes = countingBytes(33);
      expect(directBytes((tap) => tap.writeFixed(bytes))).toEqual(bytes);
    });

    it("throws when the value is not a Uint8Array", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeFixed("abc" as unknown as Uint8Array),
        TypeError,
        "must be a Uint8Array, got string",
      );
    });
  });

  describe("writeBytes", () => {
    it("writes the length and then the bytes", () => {
      expect(directBytes((tap) => tap.writeBytes(new Uint8Array([1, 2, 3]))))
        .toEqual(new Uint8Array([6, 1, 2, 3]));
    });

    it("writes only the length for an empty array", () => {
      expect(directBytes((tap) => tap.writeBytes(new Uint8Array(0))))
        .toEqual(new Uint8Array([0]));
    });

    it("writes the length as a long when it is above INT32_MAX", () => {
      // Too large to really make, so this only claims to be that long.
      const size = 2 ** 31;
      const huge = { length: size } as Uint8Array;
      const tap = new DirectSyncWritableTap();
      let written: Uint8Array | undefined;
      tap.writeFixed = (buf) => {
        written = buf;
      };

      tap.writeBytes(huge);

      expect(written).toBe(huge);
      expect(tap.toUint8Array()).toEqual(
        directBytes((other) => other.writeLong(BigInt(size))),
      );
    });
  });

  describe("writeString", () => {
    it("writes the length and then the text", () => {
      expect(directBytes((tap) => tap.writeString("abc")))
        .toEqual(new Uint8Array([6, 0x61, 0x62, 0x63]));
    });

    it("writes only the length for an empty string", () => {
      expect(directBytes((tap) => tap.writeString("")))
        .toEqual(new Uint8Array([0]));
    });

    it("counts UTF-8 bytes, not characters, in the length", () => {
      // One character that takes 3 bytes.
      expect(directBytes((tap) => tap.writeString("七")))
        .toEqual(new Uint8Array([6, 0xe4, 0xb8, 0x83]));
    });

    it("moves the text when the length takes more room than guessed", () => {
      // 32 characters, whose length would fit in one byte, take 64 UTF-8 bytes,
      // whose length needs two.
      const text = "é".repeat(32);
      expect(directBytes((tap) => tap.writeString(text))).toEqual(
        new Uint8Array([0x80, 0x01, ...new TextEncoder().encode(text)]),
      );
    });

    it("replaces half a surrogate pair", () => {
      // UTF-8 cannot hold one, so U+FFFD is written instead.
      expect(directBytes((tap) => tap.writeString("\ud800")))
        .toEqual(new Uint8Array([6, 0xef, 0xbf, 0xbd]));
    });

    it("throws when the value is not a string", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.writeString(1 as unknown as string),
        TypeError,
        "must be a string, got number",
      );
    });
  });

  describe("writeBinary", () => {
    it("writes one byte per character without a prefix", () => {
      expect(directBytes((tap) => tap.writeBinary("\x01\xff", 2)))
        .toEqual(new Uint8Array([0x01, 0xff]));
    });

    it("keeps only the low byte of each character", () => {
      expect(directBytes((tap) => tap.writeBinary("\u0123", 1)))
        .toEqual(new Uint8Array([0x23]));
    });

    it("writes nothing when the length is 0", () => {
      expect(directBytes((tap) => tap.writeBinary("abc", 0)))
        .toEqual(new Uint8Array(0));
    });
  });

  describe("length", () => {
    it("adds up over writes", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeBoolean(true);
      expect(tap.length).toBe(1);
      tap.writeDouble(1.5);
      expect(tap.length).toBe(9);
      tap.writeString("abc");
      expect(tap.length).toBe(13);
    });

    it("does not change when a value is refused", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeBoolean(true);
      assertThrows(() => tap.writeLong(2n ** 63n), RangeError);
      expect(tap.length).toBe(1);
    });
  });

  describe("toUint8Array", () => {
    it("returns a copy that later writes do not change", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array([1, 2, 3]));
      const copy = tap.toUint8Array();
      tap.truncate(0);
      tap.writeFixed(new Uint8Array([9, 9, 9]));
      expect(copy).toEqual(new Uint8Array([1, 2, 3]));
    });
  });

  describe("truncate", () => {
    it("drops the bytes after the given length", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array([1, 2, 3]));
      tap.truncate(1);
      expect(tap.length).toBe(1);
      expect(tap.toUint8Array()).toEqual(new Uint8Array([1]));
    });

    it("lets the next write take the place of the dropped bytes", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array([1, 2, 3]));
      tap.truncate(1);
      tap.writeFixed(new Uint8Array([9]));
      expect(tap.toUint8Array()).toEqual(new Uint8Array([1, 9]));
    });

    it("throws when the length is more than was written", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array([1, 2]));
      assertThrows(
        () => tap.truncate(3),
        RangeError,
        "Cannot truncate 2 bytes to 3",
      );
    });

    it("throws when the length is negative", () => {
      const tap = new DirectSyncWritableTap();
      assertThrows(
        () => tap.truncate(-1),
        RangeError,
        "Cannot truncate 0 bytes to -1",
      );
    });
  });

  describe("clear", () => {
    it("drops all bytes written", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array([1, 2, 3]));
      tap.clear(tap.capacity);
      expect(tap.length).toBe(0);
      expect(tap.toUint8Array()).toEqual(new Uint8Array(0));
    });

    it("keeps an array of the largest capacity allowed", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array(100_000));
      const grown = tap.capacity;
      tap.clear(grown);
      expect(tap.capacity).toBe(grown);
    });

    it("gives up an array larger than that", () => {
      const tap = new DirectSyncWritableTap();
      const initial = tap.capacity;
      tap.writeFixed(new Uint8Array(100_000));
      tap.clear(tap.capacity - 1);
      expect(tap.capacity).toBe(initial);
    });

    it("can be written to after giving up its array", () => {
      const tap = new DirectSyncWritableTap();
      tap.writeFixed(new Uint8Array(100_000).fill(1));
      tap.clear(0);
      // A double also needs the view on the array to be the new one.
      tap.writeDouble(-2.5);
      expect(tap.toUint8Array())
        .toEqual(new Uint8Array([0, 0, 0, 0, 0, 0, 0x04, 0xc0]));
    });
  });

  describe("growing", () => {
    it("does not grow while the bytes still fit", () => {
      const tap = new DirectSyncWritableTap();
      const initial = tap.capacity;
      tap.writeFixed(new Uint8Array(initial));
      expect(tap.capacity).toBe(initial);
    });

    it("grows for a boolean", () => {
      expectGrowsFor((tap) => tap.writeBoolean(true));
    });

    it("grows for an int", () => {
      expectGrowsFor((tap) => tap.writeInt(-1));
    });

    it("grows for a long", () => {
      expectGrowsFor((tap) => tap.writeLong(2n ** 62n));
    });

    it("grows for a float", () => {
      expectGrowsFor((tap) => tap.writeFloat(1.5));
    });

    it("grows for a double", () => {
      expectGrowsFor((tap) => tap.writeDouble(Math.PI));
    });

    it("grows for fixed bytes", () => {
      expectGrowsFor((tap) => tap.writeFixed(countingBytes(5)));
    });

    it("grows for length-prefixed bytes", () => {
      expectGrowsFor((tap) => tap.writeBytes(countingBytes(5)));
    });

    it("grows for a short ASCII string", () => {
      expectGrowsFor((tap) => tap.writeString("abc"));
    });

    it("grows for a string that needs TextEncoder", () => {
      expectGrowsFor((tap) => tap.writeString("é".repeat(700)));
    });

    it("grows for binary", () => {
      expectGrowsFor((tap) => tap.writeBinary("abc", 3));
    });

    it("grows enough for a value more than twice its size", () => {
      expectGrowsFor((tap) => tap.writeFixed(countingBytes(10_000)));
    });
  });

  describe("parity with SyncWritableTap", () => {
    it("writes the same bytes for ints", () => {
      const values = [0, -0, 2 ** 31 - 1, -(2 ** 31)];
      // Both sides of every power of two, where the varint grows a byte.
      for (let bit = 0; bit < 31; bit++) {
        values.push(2 ** bit, 2 ** bit - 1, -(2 ** bit), -(2 ** bit) - 1);
      }
      for (const value of values) {
        const write: Write = (tap) => tap.writeInt(value);
        expect(directBytes(write), `int ${value}`)
          .toEqual(referenceBytes(write));
      }
    });

    it("writes the same bytes for longs", () => {
      const values = [2n ** 63n - 1n, -(2n ** 63n)];
      // Covers the switches from 32-bit to number to BigInt arithmetic.
      for (let bit = 0n; bit < 63n; bit++) {
        const power = 2n ** bit;
        values.push(power - 1n, power, power + 1n);
        values.push(-power - 1n, -power, -power + 1n);
      }
      for (const value of values) {
        const write: Write = (tap) => tap.writeLong(value);
        expect(directBytes(write), `long ${value}`)
          .toEqual(referenceBytes(write));
      }
    });

    it("writes the same bytes for floats", () => {
      for (const value of [0, -0, 1 / 3, -5.5, 1e9, Infinity, NaN]) {
        const write: Write = (tap) => tap.writeFloat(value);
        expect(directBytes(write), `float ${value}`)
          .toEqual(referenceBytes(write));
      }
    });

    it("writes the same bytes for doubles", () => {
      for (const value of [0, -0, 1 / 3, -5.5, 1e300, Infinity, NaN]) {
        const write: Write = (tap) => tap.writeDouble(value);
        expect(directBytes(write), `double ${value}`)
          .toEqual(referenceBytes(write));
      }
    });

    it("writes the same bytes for byte arrays", () => {
      // Around the switch to `Uint8Array.set`, and where the length takes
      // another byte.
      for (const size of [0, 1, 32, 33, 63, 64, 8191, 8192]) {
        const write: Write = (tap) => tap.writeBytes(countingBytes(size));
        expect(directBytes(write), `${size} bytes`)
          .toEqual(referenceBytes(write));
      }
    });

    // One to four bytes per character, and half a surrogate pair.
    for (const char of ["a", "é", "日", "🎉", "\ud800"]) {
      // Around the switch to TextEncoder (48), and around the counts where the
      // length takes another byte for some number of bytes per character.
      const counts = [
        0,
        1,
        21,
        22,
        31,
        32,
        48,
        49,
        63,
        64,
        2730,
        2731,
        8191,
        8192,
      ];

      it(`writes the same bytes for strings of ${JSON.stringify(char)}`, () => {
        for (const count of counts) {
          const write: Write = (tap) => tap.writeString(char.repeat(count));
          expect(directBytes(write), `${count} characters`)
            .toEqual(referenceBytes(write));
        }
      });

      it(`writes the same bytes for ASCII ending in ${JSON.stringify(char)}`, () => {
        for (const count of counts) {
          const write: Write = (tap) =>
            tap.writeString("a".repeat(count) + char);
          expect(directBytes(write), `after ${count} characters`)
            .toEqual(referenceBytes(write));
        }
      });
    }

    it("writes the same bytes wherever the array runs out", () => {
      const write: Write = (tap) => {
        tap.writeInt(-1);
        tap.writeDouble(Math.PI);
        tap.writeLong(2n ** 62n);
        tap.writeString("abc");
      };
      const expected = referenceBytes(write);
      const { capacity } = new DirectSyncWritableTap();
      // Starts at each offset from which the values cross the end.
      for (let offset = capacity - 32; offset <= capacity; offset++) {
        const tap = new DirectSyncWritableTap();
        tap.writeFixed(new Uint8Array(offset));
        write(tap);
        expect(tap.toUint8Array().subarray(offset), `after ${offset} bytes`)
          .toEqual(expected);
      }
    });
  });
});
