import { assertEquals, assertStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { Buffer } from "node:buffer";
import { ReadBufferError } from "../../buffers/buffer_error.ts";
import type { SyncReadableTapLike } from "../../tap_sync.ts";
import { decodeBytes } from "../decode_bytes.ts";

/** Reads `size` bytes as they are. */
const fixed = (size: number) => ({
  readSync: (tap: SyncReadableTapLike) => tap.readFixed(size),
});

describe("decodeBytes", () => {
  it("reads a value that takes all of the bytes, without copying them", () => {
    const whole = new Uint8Array([9, 1, 2, 3, 9]);
    const value = decodeBytes(fixed(3), whole.subarray(1, 4));
    assertEquals(value, new Uint8Array([1, 2, 3]));
    assertStrictEquals(value.buffer, whole.buffer);
  });

  it("reads a value that takes no bytes", () => {
    assertEquals(decodeBytes({ readSync: () => null }, new Uint8Array()), null);
  });

  it("gives plain arrays for a Buffer, which still share its memory", () => {
    const bytes = Buffer.from([9, 1, 2]).subarray(1);
    const value = decodeBytes(fixed(2), bytes);
    assertStrictEquals(value.constructor, Uint8Array);
    assertEquals(value, new Uint8Array([1, 2]));
    assertStrictEquals(value.buffer, bytes.buffer);
  });

  it("refuses bytes that are missing or left over", () => {
    const bytes = new Uint8Array(8).subarray(2, 5);
    assertThrows(() => decodeBytes(fixed(4), bytes), ReadBufferError);
    assertThrows(
      () => decodeBytes(fixed(2), bytes),
      Error,
      "Extra data after value",
    );
  });

  it("refuses what is not a Uint8Array before reading", () => {
    let reads = 0;
    const reader = { readSync: () => reads++ };
    for (const value of [undefined, new ArrayBuffer(1), new Uint16Array(1)]) {
      assertThrows(
        () => decodeBytes(reader, value as unknown as Uint8Array),
        TypeError,
        "The bytes to read must be a Uint8Array",
      );
    }
    assertEquals(reads, 0);
  });
});
