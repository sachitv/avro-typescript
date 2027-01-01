import { Buffer } from "node:buffer";
import { assertEquals, assertStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../type/create_type.ts";
import { ValidationError } from "../error.ts";
import { IntType } from "../primitive/int_type.ts";

const RECORD = {
  type: "record",
  name: "test.Bytes",
  fields: [
    { name: "id", type: "int" },
    { name: "score", type: "double" },
    { name: "name", type: "string" },
  ],
};
const VALUE = { id: 7, score: 1.5, name: "alice" };

/** Puts `bytes` in the middle of a larger buffer, and returns a view of them. */
function framed(bytes: Uint8Array): Uint8Array {
  const frame = new Uint8Array(bytes.length + 8).fill(0xff);
  frame.set(bytes, 5);
  return frame.subarray(5, 5 + bytes.length);
}

describe("Type.fromBytes", () => {
  it("reads the same values as fromSyncBuffer, from part of a buffer", () => {
    const cases: [Parameters<typeof createType>[0], unknown][] = [
      [RECORD, VALUE],
      ["float", 0.5],
      ["long", 2n ** 60n],
      [{ type: "array", items: "double" }, [1, 2.5]],
      [["null", "string"], { string: "a" }],
      [{ type: "int", logicalType: "date" }, 20],
      [
        { type: "string", logicalType: "uuid" },
        "2c5ea4c0-4067-11e9-8bad-9b1deb4d3b7d",
      ],
    ];
    for (const [schema, value] of cases) {
      const type = createType(schema);
      const buffer = type.toSyncBuffer(value);
      const read = type.fromBytes(framed(new Uint8Array(buffer)));
      assertEquals(read, value);
      assertEquals(read, type.fromSyncBuffer(buffer));
    }
  });

  it("is not used by fromSyncBuffer, as a type may have one of its own", () => {
    class Custom extends IntType {
      override fromBytes(bytes: Uint8Array): number {
        return this.fromSyncBuffer(bytes.slice().buffer);
      }
    }
    const type = new Custom();
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(5)), 5);
    assertEquals(type.fromBytes(new Uint8Array(type.toSyncBuffer(5))), 5);
  });

  it("returns bytes and fixed values as views", () => {
    const encoded = new Uint8Array([4, 1, 2]);
    const value = createType("bytes").fromBytes(encoded) as Uint8Array;
    assertEquals(value, new Uint8Array([1, 2]));
    assertStrictEquals(value.buffer, encoded.buffer);
  });

  it("returns values that slice() copies, also from a Node.js Buffer", () => {
    const frame = Buffer.from([9, 4, 1, 2]);
    const fixed = { type: "fixed", name: "F", size: 2 } as const;
    for (const [schema, start] of [["bytes", 1], [fixed, 2]] as const) {
      const type = createType(schema);
      const value = type.fromBytes(frame.subarray(start)) as Uint8Array;
      assertStrictEquals(value.constructor, Uint8Array);
      assertStrictEquals(value.buffer, frame.buffer);
      const copy = value.slice();
      frame[2] = 99;
      assertEquals(copy, new Uint8Array([1, 2]));
      frame[2] = 1;
    }
  });

  it("refuses other typed arrays and buffers", () => {
    const type = createType("int");
    for (
      const value of [
        new Uint16Array([2]),
        new Uint8ClampedArray([2]),
        new ArrayBuffer(1),
        [2],
      ]
    ) {
      assertThrows(
        () => type.fromBytes(value as unknown as Uint8Array),
        TypeError,
        "must be a Uint8Array",
      );
    }
  });

  it("throws when bytes are missing or left over", () => {
    const type = createType(RECORD);
    const bytes = new Uint8Array(type.toSyncBuffer(VALUE));
    // The frame has more bytes, but they are not part of the view.
    const frame = framed(bytes);
    assertThrows(() => type.fromBytes(frame.subarray(0, -1)));
    const longer = new Uint8Array(frame.buffer, 5, bytes.length + 1);
    assertThrows(() => type.fromBytes(longer), Error, "Extra data after value");
  });
});

describe("Type.encodeInto", () => {
  it("writes what toSyncBuffer returns, at the offset", () => {
    const type = createType(RECORD);
    // Short and long values are copied in different ways.
    for (const name of ["", "alice", "x".repeat(100)]) {
      const value = { ...VALUE, name };
      const expected = new Uint8Array(type.toSyncBuffer(value));
      const target = new Uint8Array(expected.length + 5).fill(0xff);
      assertEquals(type.encodeInto(value, target, 3), expected.length);
      assertEquals(target.subarray(3, -2), expected);
      assertEquals([...target.subarray(0, 3), ...target.subarray(-2)], [
        0xff,
        0xff,
        0xff,
        0xff,
        0xff,
      ]);
    }
  });

  it("starts at 0 by default, and can fill the target", () => {
    const target = new Uint8Array(3);
    assertEquals(createType("string").encodeInto("ab", target), 3);
    assertEquals(target, new Uint8Array([4, 97, 98]));
  });

  it("writes to a view only within its bounds", () => {
    const frame = new Uint8Array(6);
    assertEquals(createType("int").encodeInto(1, frame.subarray(2, 4), 1), 1);
    assertEquals(frame, new Uint8Array([0, 0, 0, 2, 0, 0]));
    assertThrows(
      () => createType("string").encodeInto("ab", frame.subarray(2, 4)),
      RangeError,
      "The value takes 3 bytes, but only 2 are left in the target after offset 0",
    );
  });

  it("writes a value of no bytes at the end of the target", () => {
    assertEquals(createType("null").encodeInto(null, new Uint8Array(2), 2), 0);
  });

  it("leaves the target alone when it throws", () => {
    const type = createType(RECORD);
    const target = new Uint8Array(100);
    const invalid = { ...VALUE, name: 1 };
    assertThrows(() => type.encodeInto(invalid, target), ValidationError);
    assertThrows(
      () => type.encodeInto(VALUE, target, 95),
      RangeError,
      "but only 5 are left in the target after offset 95",
    );
    assertEquals(target, new Uint8Array(100));
    // And the next value is not affected.
    const length = type.encodeInto(VALUE, target);
    assertEquals(type.fromBytes(target.subarray(0, length)), VALUE);
  });

  it("refuses targets that are not a Uint8Array", () => {
    const type = createType("int");
    for (
      const target of [
        new Uint16Array(4),
        new Int8Array(4),
        new Float64Array(4),
        new DataView(new ArrayBuffer(4)),
        new ArrayBuffer(4),
        [0, 0, 0, 0],
        undefined,
        null,
      ]
    ) {
      assertThrows(
        () => type.encodeInto(1, target as unknown as Uint8Array),
        TypeError,
        "The target must be a Uint8Array",
      );
    }
    const buffer = Buffer.alloc(2);
    assertEquals(type.encodeInto(1, buffer), 1);
    assertEquals([...buffer], [2, 0]);
  });

  it("refuses offsets that are not in the target", () => {
    const type = createType("int");
    for (const offset of [-1, 3, 0.5, NaN]) {
      assertThrows(
        () => type.encodeInto(1, new Uint8Array(2), offset),
        RangeError,
        `Offset ${offset} is not a position in a target of 2 bytes`,
      );
    }
  });

  it("works without validation, and while another value is encoded", () => {
    const type = createType(RECORD, { validate: false });
    const inner = new Uint8Array(32);
    const value = {
      id: 7,
      score: 1.5,
      get name() {
        type.encodeInto({ ...VALUE, id: 8 }, inner);
        return "alice";
      },
    };
    const target = new Uint8Array(32);
    // The second time, there is a tap of an earlier call to use again.
    for (let i = 0; i < 2; i++) {
      inner.fill(0);
      const length = type.encodeInto(value, target.fill(0));
      assertEquals(type.fromBytes(target.subarray(0, length)), VALUE);
      assertEquals(inner[0], 16);
    }
  });

  it("can encode bytes that are in the target", () => {
    const target = new Uint8Array([1, 2, 3, 4]);
    createType("bytes").encodeInto(target.subarray(0, 3), target);
    assertEquals(target, new Uint8Array([6, 1, 2, 3]));
  });
});
