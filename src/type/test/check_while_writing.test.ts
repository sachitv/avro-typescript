import { assertEquals, assertInstanceOf, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { Type } from "../../schemas/type.ts";
import { throwInvalidError, ValidationError } from "../../schemas/error.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import { StringType } from "../../schemas/primitive/string_type.ts";
import { ArrayType } from "../../schemas/complex/array_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { UnionType } from "../../schemas/complex/union_type.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type { SyncWritableTapLike } from "../../serialization/tap_sync.ts";
import { WritableTap, type WritableTapLike } from "../../serialization/tap.ts";
import {
  CompiledWriterStrategy,
  InterpretedWriterStrategy,
} from "../../schemas/complex/record_writer_strategy.ts";

/** Schemas of every kind. The values below are tried with each of them. */
const POINT: SchemaLike = {
  type: "record",
  name: "Point",
  fields: [{ name: "x", type: "int" }, { name: "y", type: "int", default: 7 }],
};
const SCHEMAS: SchemaLike[] = [
  "null",
  "boolean",
  "int",
  "long",
  "float",
  "double",
  "bytes",
  "string",
  { type: "enum", name: "Letter", symbols: ["a", "b"] },
  { type: "fixed", name: "Pair", size: 2 },
  { type: "array", items: "int" },
  { type: "map", values: "int" },
  ["null", "int", "string"],
  ["int", "string"],
  POINT,
  { type: "string", logicalType: "uuid" },
];

const VALUES: unknown[] = [
  undefined,
  null,
  true,
  0,
  -0,
  1.5,
  NaN,
  Infinity,
  2 ** 31 - 1,
  2 ** 31,
  -(2 ** 31) - 1,
  1n,
  2n ** 63n - 1n,
  2n ** 63n,
  "",
  "a",
  "c",
  "12345678-1234-4234-8234-123456789abc",
  new Uint8Array(2),
  new Uint8Array(3),
  [],
  [1, 2],
  [1, "2"],
  [1, , 3],
  new Map(),
  new Map([["k", 1]]),
  new Map([["k", "v"]]),
  new Map([[1, 1]]),
  {},
  { int: 1 },
  { int: "1" },
  { int: undefined },
  { string: "s" },
  { null: null },
  { long: 1n },
  { int: 1, string: "s" },
  Object.create({ int: 1 }),
  Object.assign(Object.create({ string: "s" }), { int: 1 }),
  { x: 1 },
  { x: 1, y: 2 },
  { x: 1, y: "2" },
  { x: 1, y: undefined },
  { y: 2 },
  Object.create({ x: 1 }),
  Symbol("s"),
  () => 1,
];

/** The encoded value, or the error message, of a check followed by a write. */
function checkThenWrite(type: Type, value: unknown): Uint8Array | string {
  try {
    type.check(value, throwInvalidError, []);
  } catch (error) {
    return (error as Error).message;
  }
  const tap = new DirectSyncWritableTap();
  type.writeSyncUnchecked(tap, value);
  return tap.toUint8Array();
}

function checkWhileWriting(type: Type, value: unknown): Uint8Array | string {
  try {
    return new Uint8Array(type.toSyncBuffer(value));
  } catch (error) {
    assertInstanceOf(error, ValidationError);
    return error.message;
  }
}

describe("checking while writing", () => {
  for (const schema of SCHEMAS) {
    it(`matches a check and then a write for ${JSON.stringify(schema)}`, () => {
      // On its own, and inside each type that has children, so that the path in
      // the error is compared too.
      const wrappers: [SchemaLike, (value: unknown) => unknown][] = [
        [schema, (value) => value],
        [{ type: "array", items: schema }, (value) => [value]],
        [{ type: "map", values: schema }, (value) => new Map([["k", value]])],
        [{
          type: "record",
          name: "Outer",
          fields: [{ name: "before", type: "string" }, {
            name: "inner",
            type: schema,
          }],
        }, (value) => ({ before: "b", inner: value })],
      ];
      for (const [wrapped, wrap] of wrappers) {
        const type = createType(wrapped);
        for (const value of VALUES) {
          assertEquals(
            checkWhileWriting(type, wrap(value)),
            checkThenWrite(type, wrap(value)),
          );
        }
      }
    });
  }

  it("leaves the tap as it was when a value is invalid", () => {
    const type = createType({ type: "array", items: "int" });
    const tap = new DirectSyncWritableTap();
    type.appendTo(tap, [1, 2]);
    const before = tap.toUint8Array();
    assertThrows(() => type.appendTo(tap, [3, "4"]), ValidationError);
    assertEquals(tap.toUint8Array(), before);
  });

  it("obeys a type that only overrides the check", () => {
    class PositiveIntType extends IntType {
      public override check(...args: Parameters<IntType["check"]>): boolean {
        const [value, errorHook, path = []] = args;
        const isValid = super.check(value) && (value as number) > 0;
        if (!isValid) {
          errorHook?.(path, value, this);
        }
        return isValid;
      }
    }
    const type = new ArrayType({ items: new PositiveIntType() });
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer([1])), [1]);
    assertThrows(() => type.toSyncBuffer([1, -1]), ValidationError, "'-1'");
  });

  it("obeys a type that sets its check as a class field", () => {
    class PositiveIntType extends IntType {
      public override check = (
        ...[value, errorHook, path = []]: Parameters<
          IntType["check"]
        >
      ): boolean => {
        const isValid = typeof value === "number" && value > 0;
        if (!isValid) {
          errorHook?.(path, value, this);
        }
        return isValid;
      };
    }
    const positive = new PositiveIntType();
    const list = new ArrayType({ items: positive });
    assertEquals(positive.fromSyncBuffer(positive.toSyncBuffer(1)), 1);
    assertThrows(() => positive.toSyncBuffer(-1), ValidationError);
    assertThrows(() => list.toSyncBuffer([1, -1]), ValidationError);
  });

  it("does not hide an error thrown by the value itself", () => {
    const point = createType(POINT);
    let reads = 0;
    // Fails when first read, and gives an invalid value after that.
    const value = {
      get x() {
        if (reads++ === 0) {
          throw new TypeError("getter failed");
        }
        return "invalid";
      },
    };
    assertThrows(() => point.toSyncBuffer(value), TypeError, "getter failed");
  });

  it("obeys a type that only overrides the write", async () => {
    class UpperCaseType extends StringType {
      public override async writeUnchecked(
        tap: WritableTapLike,
        value: string,
      ): Promise<void> {
        await super.writeUnchecked(tap, value.toUpperCase());
      }
      public override writeSyncUnchecked(
        tap: SyncWritableTapLike,
        value: string,
      ): void {
        super.writeSyncUnchecked(tap, value.toUpperCase());
      }
    }
    const upper = new UpperCaseType();
    assertEquals(upper.fromSyncBuffer(upper.toSyncBuffer("abc")), "ABC");

    // As a record field too, on every path.
    for (const validate of [true, false]) {
      const record = new RecordType({
        ...resolveNames({ name: "Shouting" }),
        fields: [{ name: "text", type: upper }],
        validate,
      });
      const viaTap = new DirectSyncWritableTap();
      record.writeSync(viaTap, { text: "abc" });
      const buffer = record.toSyncBuffer({ text: "abc" });
      assertEquals(record.fromSyncBuffer(buffer), { text: "ABC" });
      assertEquals(new Uint8Array(buffer), viaTap.toUint8Array());
      const viaAsyncTap = new ArrayBuffer(buffer.byteLength);
      await record.write(new WritableTap(viaAsyncTap), { text: "abc" });
      assertEquals(viaAsyncTap, buffer);
    }
  });

  it("refuses an undefined union value, whatever its branch accepts", () => {
    class LenientIntType extends IntType {
      public override check(): boolean {
        return true;
      }
    }
    const union = new UnionType({ types: [new LenientIntType()] });
    assertThrows(() => union.toSyncBuffer({ int: undefined }), ValidationError);
  });

  it("uses a record's own writer strategy", () => {
    class CountingStrategy extends CompiledWriterStrategy {
      public records = 0;
      public override assembleSyncRecordWriter(
        ...args: Parameters<CompiledWriterStrategy["assembleSyncRecordWriter"]>
      ) {
        const write = super.assembleSyncRecordWriter(...args);
        return (...writeArgs: Parameters<typeof write>) => {
          this.records++;
          write(...writeArgs);
        };
      }
    }
    const strategy = new CountingStrategy();
    for (const writerStrategy of [strategy, new InterpretedWriterStrategy()]) {
      const type = createType(POINT, { writerStrategy });
      const buffer = type.toSyncBuffer({ x: 1, y: 7 });
      assertEquals(type.fromSyncBuffer(buffer), { x: 1, y: 7 });
      assertThrows(() => type.toSyncBuffer({ x: "1", y: 7 }), ValidationError);
    }
    assertEquals(strategy.records, 1);
  });
});
