import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { Type } from "../../schemas/type.ts";
import {
  ReadableTap,
  type ReadableTapLike,
  WritableTap,
  type WritableTapLike,
} from "../../serialization/tap.ts";
import {
  SyncReadableTap,
  type SyncReadableTapLike,
  SyncWritableTap,
  type SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { ArrayType } from "../../schemas/complex/array_type.ts";
import { MapType } from "../../schemas/complex/map_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { UnionType } from "../../schemas/complex/union_type.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { BooleanType } from "../../schemas/primitive/boolean_type.ts";
import { BytesType } from "../../schemas/primitive/bytes_type.ts";
import { DoubleType } from "../../schemas/primitive/double_type.ts";
import { FloatType } from "../../schemas/primitive/float_type.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import { LongType } from "../../schemas/primitive/long_type.ts";
import { NullType } from "../../schemas/primitive/null_type.ts";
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

  it("write the same bytes as writing through a tap", async () => {
    const size = encoded.byteLength;
    const buffer = new ArrayBuffer(size);
    await type.write(new WritableTap(buffer), VALUE);
    assertEquals(encoded, buffer);
    const syncBuffer = new ArrayBuffer(size);
    type.writeSync(new SyncWritableTap(syncBuffer), VALUE);
    assertEquals(encoded, syncBuffer);
    assertEquals(await type.toBuffer(VALUE), buffer);
  });

  it("write nested values that outgrow the tap's first array", () => {
    // Takes several times the 1 KB the tap starts with, so it has to grow in
    // the middle of the children, more than once.
    const children = Array.from({ length: 500 }, (_, n) => ({
      n,
      next: { Child: { n: -n, next: null } },
    }));
    const value = { ...VALUE, children };
    const buffer = type.toSyncBuffer(value);

    const expected = new ArrayBuffer(buffer.byteLength);
    type.writeSync(new SyncWritableTap(expected), value);
    assertEquals(buffer, expected);
    assertEquals(type.fromSyncBuffer(buffer), value);
  });

  it("do not share memory between calls", () => {
    const strings = createType("string");
    const first = strings.toSyncBuffer("first");
    const large = strings.toSyncBuffer("x".repeat(100_000));
    strings.toSyncBuffer("other");
    assertEquals(strings.fromSyncBuffer(first), "first");
    assertEquals(strings.fromSyncBuffer(large), "x".repeat(100_000));
  });

  it("can be written while the same type is already writing", () => {
    const point = createType({
      type: "record",
      name: "Point",
      fields: [{ name: "x", type: "int" }, { name: "y", type: "int" }],
    });
    let nested: ArrayBuffer | undefined;
    const value = {
      x: 1,
      get y() {
        nested = point.toSyncBuffer({ x: 3, y: 4 });
        return 2;
      },
    };
    const buffer = point.toSyncBuffer(value);
    assertEquals(point.fromSyncBuffer(buffer), { x: 1, y: 2 });
    assertEquals(point.fromSyncBuffer(nested!), { x: 3, y: 4 });
  });

  it("can be written after a value that failed", () => {
    const unchecked = createType({ type: "array", items: "int" }, {
      validate: false,
    });
    assertThrows(() => unchecked.toSyncBuffer([1, 2, "3"]), RangeError);
    const buffer = unchecked.toSyncBuffer([4]);
    assertEquals(unchecked.fromSyncBuffer(buffer), [4]);
  });

  it("refuse values of the wrong kind, even unchecked", async () => {
    const cases: [SchemaLike, unknown[]][] = [
      [{ type: "fixed", name: "Four", size: 4 }, [
        new ArrayBuffer(4),
        4,
      ]],
      ["string", [123, new URL("http://x.test/" + "a".repeat(2000))]],
      ["bytes", [123, "abc"]],
    ];
    for (const [schema, values] of cases) {
      const unchecked = createType({
        type: "record",
        name: "Unchecked",
        fields: [{ name: "field", type: schema }, { name: "n", type: "int" }],
      }, { validate: false });
      for (const field of values) {
        assertThrows(() => unchecked.toSyncBuffer({ field, n: 1 }));
        await assertRejects(() => unchecked.toBuffer({ field, n: 1 }));
      }
    }
  });
});

/**
 * Makes a type that writes its values twice, and reads them twice. If anything
 * skips one of its methods, the bytes no longer add up.
 */
function writeTwice<T>(BuiltIn: new (params: T) => Type, params: T): Type {
  // Any class will do here, as they are all used the same way.
  class TwiceType extends (BuiltIn as unknown as new (params: T) => IntType) {
    public override async writeUnchecked(tap: WritableTapLike, value: number) {
      await super.writeUnchecked(tap, value);
      await super.writeUnchecked(tap, value);
    }
    public override writeSyncUnchecked(
      tap: SyncWritableTapLike,
      value: number,
    ) {
      super.writeSyncUnchecked(tap, value);
      super.writeSyncUnchecked(tap, value);
    }
    public override async read(tap: ReadableTapLike) {
      await super.read(tap);
      return await super.read(tap);
    }
    public override readSync(tap: SyncReadableTapLike) {
      super.readSync(tap);
      return super.readSync(tap);
    }
  }
  return new TwiceType(params);
}

describe("custom types inside other types", () => {
  for (const validate of [true, false]) {
    const pair = {
      ...resolveNames({ name: "Pair" }),
      fields: [{ name: "n", type: new IntType() }],
      validate,
    };
    const cases: [string, Type, unknown][] = [
      ["null", writeTwice(NullType, validate), null],
      ["boolean", writeTwice(BooleanType, validate), true],
      ["int", writeTwice(IntType, validate), 1],
      ["long", writeTwice(LongType, validate), 1n],
      ["float", writeTwice(FloatType, validate), 1],
      ["double", writeTwice(DoubleType, validate), 1],
      ["bytes", writeTwice(BytesType, validate), new Uint8Array(1)],
      ["string", writeTwice(StringType, validate), "a"],
      ["Pair", writeTwice(RecordType, pair), { n: 1 }],
    ];
    for (const [name, custom, value] of cases) {
      const wrapped = value === null ? null : { [name]: value };
      const holders: [string, Type, unknown][] = [
        ["array", new ArrayType({ items: custom, validate }), [value, value]],
        [
          "map",
          new MapType({ values: custom, validate }),
          new Map([["k", value]]),
        ],
        ["union", new UnionType({ types: [custom], validate }), wrapped],
        [
          "record",
          new RecordType({
            ...resolveNames({ name: "Holder" }),
            // The last field is only right if the one before it was read twice.
            fields: [
              { name: "field", type: custom },
              { name: "after", type: new IntType() },
            ],
            validate,
          }),
          { field: value, after: 5 },
        ],
      ];
      for (const [holderName, holder, held] of holders) {
        it(`use their own methods: ${name} in ${holderName}, validate: ${validate}`, async () => {
          const buffer = holder.toSyncBuffer(held);
          assertEquals(await holder.toBuffer(held), buffer);
          const viaTap = new ArrayBuffer(buffer.byteLength);
          await holder.write(new WritableTap(viaTap), held);
          assertEquals(viaTap, buffer);
          const viaSyncTap = new ArrayBuffer(buffer.byteLength);
          holder.writeSync(new SyncWritableTap(viaSyncTap), held);
          assertEquals(viaSyncTap, buffer);

          assertEquals(holder.fromSyncBuffer(buffer), held);
          assertEquals(await holder.fromBuffer(buffer), held);
          assertEquals(await holder.read(new ReadableTap(buffer)), held);
          assertEquals(holder.readSync(new SyncReadableTap(buffer)), held);
        });
      }
    }
  }
});
