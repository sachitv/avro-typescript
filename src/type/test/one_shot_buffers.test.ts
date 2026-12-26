import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { Type } from "../../schemas/type.ts";
import { ReadableTap, type ReadableTapLike } from "../../serialization/tap.ts";
import {
  SyncReadableTap,
  type SyncReadableTapLike,
} from "../../serialization/tap_sync.ts";
import { ArrayType } from "../../schemas/complex/array_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { UnionType } from "../../schemas/complex/union_type.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { BooleanType } from "../../schemas/primitive/boolean_type.ts";
import { BytesType } from "../../schemas/primitive/bytes_type.ts";
import { DoubleType } from "../../schemas/primitive/double_type.ts";
import { FloatType } from "../../schemas/primitive/float_type.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import { LongType } from "../../schemas/primitive/long_type.ts";
import { StringType } from "../../schemas/primitive/string_type.ts";

/** A record with every kind of field, used by all the tests below. */
const SCHEMA: SchemaLike = {
  type: "record",
  name: "Everything",
  fields: [
    { name: "nothing", type: "null" },
    { name: "flag", type: "boolean" },
    { name: "small", type: "int" },
    { name: "big", type: "long" },
    { name: "ratio", type: "float" },
    { name: "precise", type: "double" },
    { name: "raw", type: "bytes" },
    { name: "text", type: "string" },
    {
      name: "color",
      type: { type: "enum", name: "Color", symbols: ["R", "G"] },
    },
    { name: "id", type: { type: "fixed", name: "Id", size: 3 } },
    { name: "list", type: { type: "array", items: "string" } },
    { name: "table", type: { type: "map", values: "long" } },
    { name: "choice", type: ["null", "int", "Id"] },
    {
      name: "children",
      type: {
        type: "array",
        items: {
          type: "record",
          name: "Child",
          fields: [{ name: "n", type: "int" }, {
            name: "next",
            type: ["null", "Child"],
          }],
        },
      },
    },
  ],
};

const VALUE = {
  nothing: null,
  flag: true,
  small: -70_000,
  big: 2n ** 60n,
  ratio: 0.5,
  precise: Math.PI,
  raw: new Uint8Array([0, 127, 255]),
  text: "naïve 日本 🎉",
  color: "G",
  id: new Uint8Array([1, 2, 3]),
  list: ["", "a", "x".repeat(100)],
  table: new Map([["min", -(2n ** 63n)], ["zero", 0n]]),
  choice: { Id: new Uint8Array([7, 8, 9]) },
  children: [{ n: 1, next: { Child: { n: 2, next: null } } }],
};

describe("one-shot buffers", () => {
  const type: Type = createType(SCHEMA);
  const encoded = type.toSyncBuffer(VALUE);

  it("read the same value as reading through a tap", async () => {
    assertEquals(await type.read(new ReadableTap(encoded)), VALUE);
    assertEquals(type.readSync(new SyncReadableTap(encoded)), VALUE);
    assertEquals(type.fromSyncBuffer(encoded), VALUE);
    assertEquals(await type.fromBuffer(encoded), VALUE);
  });

  it("read values the way a custom type does", async () => {
    const cases: [new () => Type, unknown][] = [
      [BooleanType, true],
      [IntType, 1],
      [LongType, 1n],
      [FloatType, 1],
      [DoubleType, 1],
      [StringType, "a"],
      [BytesType, new Uint8Array(1)],
    ];
    for (const [BuiltIn, value] of cases) {
      // Any of the classes will do here, as they are all used the same way.
      class CustomType extends (BuiltIn as typeof IntType) {
        public override readSync(tap: SyncReadableTapLike): number {
          super.readSync(tap);
          return -1;
        }
      }
      const items: Type = new CustomType();
      const array = new ArrayType({ items });
      const record = new RecordType({
        ...resolveNames({ name: "Holder" }),
        fields: [{ name: "field", type: items }],
      });
      const arrayBytes = array.toSyncBuffer([value, value]);
      const recordBytes = record.toSyncBuffer({ field: value });
      assertEquals(array.fromSyncBuffer(arrayBytes), [-1, -1]);
      assertEquals(await array.fromBuffer(arrayBytes), [-1, -1]);
      assertEquals(record.fromSyncBuffer(recordBytes), { field: -1 });
    }
  });

  it("read records the way a custom record type does", async () => {
    class TaggedRecordType extends RecordType {
      public override async read(tap: ReadableTapLike) {
        return { ...await super.read(tap), tagged: true };
      }
      public override readSync(tap: SyncReadableTapLike) {
        return { ...super.readSync(tap), tagged: true };
      }
    }
    const tagged = new TaggedRecordType({
      ...resolveNames({ name: "Tagged" }),
      fields: [{ name: "n", type: new IntType() }],
    });
    const array = new ArrayType({ items: tagged });
    const arrayBytes = array.toSyncBuffer([{ n: 1 }, { n: 2 }]);
    const items = [{ n: 1, tagged: true }, { n: 2, tagged: true }];
    assertEquals(array.fromSyncBuffer(arrayBytes), items);
    assertEquals(await array.read(new ReadableTap(arrayBytes)), items);
    const union = new UnionType({ types: [tagged] });
    const unionBytes = union.toSyncBuffer({ Tagged: { n: 1 } });
    const wrapped = { Tagged: { n: 1, tagged: true } };
    assertEquals(union.fromSyncBuffer(unionBytes), wrapped);
    assertEquals(await union.read(new ReadableTap(unionBytes)), wrapped);
  });
});
