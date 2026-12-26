/**
 * Checks DirectSyncReadableTap on data that is cut short or corrupted: it must
 * never decode bytes that are not there, and otherwise agree with
 * SyncReadableTap.
 */
import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { Type } from "../../schemas/type.ts";
import { createType, type SchemaLike } from "../../type/create_type.ts";
import { ReadBufferError } from "../buffers/buffer_error.ts";
import { DirectSyncReadableTap } from "../direct_tap_sync.ts";
import { SyncReadableTap, type SyncReadableTapLike } from "../tap_sync.ts";

const bytes = (...values: number[]) => Uint8Array.from(values);

const SCHEMAS: [name: string, schema: SchemaLike, value: unknown][] = [
  ["boolean", "boolean", true],
  ["int", "int", -123456789],
  ["short long", "long", 1234567n],
  ["long long", "long", -(2n ** 62n)],
  ["float", "float", 1.5],
  ["double", "double", Math.PI],
  ["bytes", "bytes", bytes(1, 2, 3, 200)],
  ["string", "string", "héllo"],
  ["fixed", { type: "fixed", name: "F", size: 3 }, bytes(9, 8, 7)],
  ["enum", { type: "enum", name: "E", symbols: ["A", "B"] }, "B"],
  ["union", ["null", "string"], { string: "abc" }],
  ["map", { type: "map", values: "long" }, new Map([["a", 1n], ["b", 300n]])],
  ["int array", { type: "array", items: "int" }, [1, -200, 30000]],
  ["long array", { type: "array", items: "long" }, [1n, 2n ** 60n, -5n]],
  ["float array", { type: "array", items: "float" }, [1.5, -2]],
  ["double array", { type: "array", items: "double" }, [0.1, 2]],
  ["boolean array", { type: "array", items: "boolean" }, [true, false]],
  ["string array", { type: "array", items: "string" }, ["a", "", "ccc"]],
  ["record array", {
    type: "array",
    items: {
      type: "record",
      name: "R",
      fields: [{ name: "a", type: "int" }, { name: "b", type: "bytes" }],
    },
  }, [{ a: 1, b: bytes(5) }, { a: 700, b: bytes() }]],
];

type Outcome = { value: unknown; consumed: Uint8Array } | { error: string };

function readWith(tap: SyncReadableTapLike, type: Type): Outcome {
  try {
    const value = type.readSync(tap);
    return { value, consumed: tap.getValue() };
  } catch (error) {
    return { error: (error as Error).name };
  }
}

/** Reads `data` with both taps, checking that they agree. */
function assertSameRead(type: Type, data: Uint8Array): void {
  const direct = readWith(new DirectSyncReadableTap(data), type);
  const safe = readWith(new SyncReadableTap(data.slice().buffer), type);
  if ("error" in safe) {
    // Which of several problems is reported first may differ.
    assertEquals("error" in direct, true, `${data}`);
  } else {
    assertEquals(direct, safe, `${data}`);
  }
}

describe("DirectSyncReadableTap on bad data", () => {
  for (const [name, schema, value] of SCHEMAS) {
    const type = createType(schema);
    const encoded = new Uint8Array(type.toSyncBuffer(value));

    it(`throws ReadBufferError for ${name} data cut short`, () => {
      for (let end = 0; end < encoded.length; end++) {
        const data = encoded.subarray(0, end);
        for (const method of ["readSync", "skipSync"] as const) {
          assertThrows(
            () => type[method](new DirectSyncReadableTap(data)),
            ReadBufferError,
            "Operation exceeds buffer bounds",
          );
        }
      }
    });

    it(`agrees with SyncReadableTap on corrupted ${name} data`, () => {
      assertSameRead(type, encoded);
      for (let at = 0; at < encoded.length; at++) {
        for (let byte = 0; byte < 256; byte++) {
          const data = encoded.slice();
          data[at] = byte;
          assertSameRead(type, data);
        }
      }
    });
  }

  it("fails on a huge array count without reading that many items", () => {
    // Zig-zag varint for 2^31 - 1 items, then a single byte of data.
    const data = bytes(0xfe, 0xff, 0xff, 0xff, 0x0f, 2);
    for (
      const items of ["int", "long", "float", "double", "boolean", "string"]
    ) {
      const type = createType({ type: "array", items } as SchemaLike);
      assertThrows(
        () => type.readSync(new DirectSyncReadableTap(data)),
        ReadBufferError,
      );
    }
  });

  it("never moves backwards", () => {
    const tap = new DirectSyncReadableTap(bytes(1, 2, 3), 2);
    const message =
      "Offset and size must be non-negative. Got offset=2, size=-1";
    assertThrows(() => tap.readFixed(-1), ReadBufferError, message);
    assertThrows(() => tap.skipFixed(-1), ReadBufferError, message);
    assertEquals(tap.pos, 2);
  });

  it("leaves the result alone when a bulk count is too large", () => {
    const result = [5, 6];
    const tap = new DirectSyncReadableTap(bytes(2, 2));
    assertThrows(() => tap.readIntArrayInto(result, 0, 3), ReadBufferError);
    assertEquals(result, [5, 6]);
  });

  it("refuses to read from a negative position", () => {
    const at = () => new DirectSyncReadableTap(bytes(2, 2, 2), -1);
    const reads: ((tap: DirectSyncReadableTap) => unknown)[] = [
      (tap) => tap.readBoolean(),
      (tap) => tap.readInt(),
      (tap) => tap.readLong(),
      (tap) => tap.skipLong(),
      (tap) => tap.readString(),
      (tap) => tap.readFixed(1),
      (tap) => tap.readIntArrayInto([], 0, 1),
    ];
    for (const read of reads) {
      assertThrows(() => read(at()), ReadBufferError, "Got offset=-1");
    }
  });
});
