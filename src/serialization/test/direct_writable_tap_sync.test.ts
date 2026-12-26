import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DirectSyncWritableTap } from "../direct_writable_tap_sync.ts";
import { SyncWritableTap, type SyncWritableTapLike } from "../tap_sync.ts";

type Write = (tap: SyncWritableTapLike) => void;

/** The bytes `SyncWritableTap` writes, which these tests take as correct. */
function expectedBytes(write: Write): Uint8Array {
  const buffer = new ArrayBuffer(100_000);
  const tap = new SyncWritableTap(buffer);
  write(tap);
  return new Uint8Array(buffer, 0, tap.getPos());
}

/** Checks that both taps write the same bytes, after `offset` other bytes. */
function assertSameBytes(write: Write, message: string, offset = 0): void {
  const tap = new DirectSyncWritableTap();
  tap.writeFixed(new Uint8Array(offset));
  write(tap);
  assertEquals(
    tap.toUint8Array().subarray(offset),
    expectedBytes(write),
    message,
  );
  assertEquals(tap.length, offset + expectedBytes(write).length, message);
}

describe("DirectSyncWritableTap", () => {
  it("writes ints like SyncWritableTap", () => {
    const values = [0, -0, 2 ** 31 - 1, -(2 ** 31)];
    // Both sides of every power of two, where the varint grows a byte.
    for (let bit = 0; bit < 31; bit++) {
      values.push(2 ** bit, 2 ** bit - 1, -(2 ** bit), -(2 ** bit) - 1);
    }
    for (const value of values) {
      assertSameBytes((tap) => tap.writeInt(value), `int ${value}`);
    }
  });

  it("writes longs like SyncWritableTap", () => {
    const values = [2n ** 63n - 1n, -(2n ** 63n)];
    // Covers the switches from 32-bit to number to BigInt arithmetic.
    for (let bit = 0n; bit < 63n; bit++) {
      const power = 2n ** bit;
      values.push(power - 1n, power, power + 1n);
      values.push(-power - 1n, -power, -power + 1n);
    }
    for (const value of values) {
      assertSameBytes((tap) => tap.writeLong(value), `long ${value}`);
    }
  });

  it("writes strings like SyncWritableTap", () => {
    // One to four bytes per character, and half a surrogate pair, which UTF-8
    // replaces.
    for (const char of ["a", "é", "日", "🎉", "\ud800"]) {
      // Lengths around the switch to TextEncoder, and around the lengths where
      // the prefix takes another byte.
      for (
        const count of [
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
        ]
      ) {
        for (const str of [char.repeat(count), "a".repeat(count) + char]) {
          assertSameBytes(
            (tap) => tap.writeString(str),
            `${count} x ${char}, ${str.length} long`,
          );
        }
      }
    }
  });

  it("writes the other values like SyncWritableTap", () => {
    const bytes = (size: number) =>
      Uint8Array.from({ length: size }, (_, i) => i);
    const writes: Record<string, Write> = {
      "true": (tap) => tap.writeBoolean(true),
      "false": (tap) => tap.writeBoolean(false),
      "float": (tap) => tap.writeFloat(1 / 3),
      "double": (tap) => tap.writeDouble(-1 / 3),
      "no fixed": (tap) => tap.writeFixed(bytes(0)),
      "short fixed": (tap) => tap.writeFixed(bytes(32)),
      "long fixed": (tap) => tap.writeFixed(bytes(33)),
      "bytes": (tap) => tap.writeBytes(bytes(200)),
      "binary": (tap) => tap.writeBinary("\u0001\u00ff\u0123", 3),
      "no binary": (tap) => tap.writeBinary("abc", 0),
    };
    for (const [name, write] of Object.entries(writes)) {
      assertSameBytes(write, name);
    }
  });

  it("keeps what it has written when it grows", () => {
    const text = "é".repeat(700);
    // Starts at each of the last offsets before the first array is full.
    for (let offset = 1000; offset <= 1024; offset++) {
      assertSameBytes(
        (tap) => {
          tap.writeInt(-1);
          tap.writeDouble(Math.PI);
          tap.writeLong(2n ** 62n);
          tap.writeString("abc");
          tap.writeString(text);
        },
        `after ${offset} bytes`,
        offset,
      );
    }
  });

  it("refuses values that do not fit", () => {
    const tap = new DirectSyncWritableTap();
    for (const value of [2 ** 31, -(2 ** 31) - 1, 1.5, NaN, "1"]) {
      assertThrows(
        () => tap.writeInt(value as number),
        RangeError,
        "out of range for Avro int",
      );
    }
    for (const value of [2n ** 63n, -(2n ** 63n) - 1n]) {
      assertThrows(
        () => tap.writeLong(value),
        RangeError,
        "out of range for Avro long",
      );
    }
    assertThrows(
      () => tap.writeLong(1 as unknown as bigint),
      TypeError,
      "must be a bigint, got number",
    );
    assertEquals(tap.length, 0);
    assertEquals(tap.isValid(), true);
  });

  it("writes byte arrays longer than an int", () => {
    // Too large to really make, so this only claims to be that long.
    const size = 2 ** 31;
    const tap = new DirectSyncWritableTap();
    let written: Uint8Array | undefined;
    tap.writeFixed = (buf) => written = buf;
    const huge = { length: size } as Uint8Array;
    tap.writeBytes(huge);
    assertEquals(written, huge);
    assertEquals(
      tap.toUint8Array(),
      expectedBytes((other) => other.writeLong(BigInt(size))),
    );
  });

  it("drops bytes when truncated", () => {
    const tap = new DirectSyncWritableTap();
    tap.writeFixed(new Uint8Array([1, 2, 3]));
    const before = tap.toUint8Array();
    tap.truncate(1);
    tap.writeFixed(new Uint8Array([9]));
    assertEquals(tap.toUint8Array(), new Uint8Array([1, 9]));
    // A copy taken earlier does not change.
    assertEquals(before, new Uint8Array([1, 2, 3]));
    assertThrows(() => tap.truncate(3), RangeError, "Cannot truncate 2 bytes");
    assertThrows(() => tap.truncate(-1), RangeError, "Cannot truncate");
  });
});
