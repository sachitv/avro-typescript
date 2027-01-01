import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../../../avro_reader.ts";
import { SyncAvroReader } from "../../../avro_reader_sync.ts";
import { AvroWriter } from "../../../avro_writer.ts";
import { SyncAvroWriter } from "../../../avro_writer_sync.ts";
import { SyncInMemoryWritableBuffer } from "../../../serialization/buffers/in_memory_buffer_sync.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import {
  ReadableTap,
  WritableTap,
  type WritableTapLike,
} from "../../../serialization/tap.ts";
import type { SyncWritableTapLike } from "../../../serialization/tap_sync.ts";
import {
  createType,
  type SchemaLike,
  type ValueOptions,
} from "../../../type/create_type.ts";
import { getCodegen, registerCodegen } from "../../codegen/codegen.ts";
import { FunctionCodegen } from "../../codegen/function_codegen.ts";
import { ValidationError } from "../../error.ts";
import { NullType } from "../../primitive/null_type.ts";
import { StringType } from "../../primitive/string_type.ts";
import type { Type } from "../../type.ts";
import { UnionType } from "../union_type.ts";
import { kindOfType, kindOfValue } from "../value_kind.ts";

const AUTO: ValueOptions = { wrapUnions: "auto" };

const RECORD = {
  type: "record",
  name: "R",
  fields: [{ name: "a", type: ["null", "int"], default: null }],
};
const FIXED = { type: "fixed", name: "F", size: 2 };
const ENUM = { type: "enum", name: "E", symbols: ["A", "B"] };
const logical = (type: unknown, logicalType: string, more = {}) =>
  ({ type, logicalType, ...more }) as SchemaLike;

/** A union with a branch of every kind, a value of each, and its key. */
const ALL: [schema: SchemaLike, value: unknown, key: string][] = [
  ["null", null, ""],
  ["boolean", false, "boolean"],
  ["double", 1.5, "double"],
  ["long", 5n, "long"],
  ["string", "", "string"],
  ["bytes", new Uint8Array([1]), "bytes"],
  [{ type: "array", items: "int" }, [1], "array"],
  [{ type: "map", values: "int" }, new Map([["k", 1]]), "map"],
  [logical({ ...FIXED, size: 12 }, "duration"), {
    months: 1,
    days: 2,
    millis: 3,
  }, "F"],
];

/** Runs a test with generated code and without. */
function forEachCodegen(run: () => void | Promise<void>) {
  return async () => {
    const previous = getCodegen();
    try {
      for (const codegen of [undefined, new FunctionCodegen()]) {
        registerCodegen(codegen);
        await run();
      }
    } finally {
      registerCodegen(previous);
    }
  };
}

/** Writes and reads a value in every way there is. Returns the bytes. */
async function roundTrip(
  schema: SchemaLike,
  value: unknown,
  options: ValueOptions = AUTO,
): Promise<Uint8Array> {
  const type = createType(schema, options);
  const unchecked = createType(schema, { ...options, validate: false });
  const buffer = type.toSyncBuffer(value);
  const bytes = new Uint8Array(buffer);
  assertEquals(new Uint8Array(unchecked.toSyncBuffer(value)), bytes);
  assertEquals(type.fromSyncBuffer(buffer), value);
  assertEquals(await type.read(new ReadableTap(buffer)), value);
  const written = new ArrayBuffer(bytes.length);
  await type.write(new WritableTap(written), value);
  assertEquals(new Uint8Array(written), bytes);
  assert(type.isValid(value));
  assertEquals(type.cloneFromValue(value), value);
  return bytes;
}

describe("unions without wrappers", () => {
  it(
    "have the same bytes as with them",
    forEachCodegen(async () => {
      const schema = ALL.map(([branch]) => branch);
      const wrapped = createType(schema);
      for (const [, value, key] of ALL) {
        const expected = wrapped.toSyncBuffer(
          value === null ? null : { [key]: value },
        );
        assertEquals(await roundTrip(schema, value), new Uint8Array(expected));
      }
    }),
  );

  it(
    "tell records, dates and enums from null",
    forEachCodegen(async () => {
      const date = logical("long", "timestamp-millis");
      await roundTrip(["null", RECORD], { a: 5 });
      await roundTrip(["null", RECORD], { a: null });
      await roundTrip([ENUM, "null"], "B");
      await roundTrip(["null", date, RECORD], new Date(5));
      await roundTrip(["null", date, RECORD], { a: 1 });
    }),
  );

  it(
    "work inside other types",
    forEachCodegen(async () => {
      await roundTrip({ type: "array", items: ["null", "string"] }, [
        "a",
        null,
      ]);
      await roundTrip({
        type: "record",
        name: "O",
        fields: [
          { name: "u", type: ["null", RECORD] },
          { name: "v", type: ["string", { type: "array", items: "R" }] },
        ],
      }, { u: { a: 1 }, v: [{ a: 2 }, { a: null }] });
    }),
  );

  it(
    "refuse values of no branch, and say where",
    forEachCodegen(async () => {
      const schema = {
        type: "record",
        name: "O",
        fields: [{ name: "u", type: ["null", "int", RECORD] }],
      };
      const type = createType(schema, AUTO);
      const unchecked = createType(schema, { ...AUTO, validate: false });
      for (
        const u of ["a", undefined, true, 1n, [], new Map(), new Date(), {
          a: { int: 1 },
        }]
      ) {
        assert(!type.isValid({ u }));
        assertThrows(() => type.toSyncBuffer({ u }), ValidationError);
        const tap = new WritableTap(new ArrayBuffer(9));
        await assertRejects(() => type.write(tap, { u }), ValidationError);
        assertThrows(() => unchecked.toSyncBuffer({ u }), ValidationError);
      }
      // The path has the parts of the value, and not the name of a branch.
      assertThrows(
        () => type.toSyncBuffer({ u: { a: 0.5 } }),
        ValidationError,
        "at path: \nu\n  a",
      );
      const noNull = createType(["int", "string"], AUTO);
      assert(!noNull.isValid(null));
      assertThrows(() => noNull.toSyncBuffer(null), ValidationError);
    }),
  );
});

describe("wrapUnions", () => {
  const AMBIGUOUS: SchemaLike[] = [
    ["int", "double"],
    ["null", "string", ENUM],
    ["bytes", FIXED],
    ["long", logical("bytes", "decimal", { precision: 4 })],
    [RECORD, { ...RECORD, name: "R2" }],
    ["string", logical("int", "date"), "float"],
    ["int", "double", "string"],
  ];

  it("keeps wrappers by default", () => {
    for (const options of [undefined, { wrapUnions: "always" } as const]) {
      const type = createType(["null", "string"], options) as UnionType;
      assert(type.isWrapped());
      assert(!type.isValid("a"));
      assert(type.isValid({ string: "a" }));
    }
  });

  it("keeps wrappers of ambiguous unions with auto", async () => {
    for (const schema of AMBIGUOUS) {
      assert((createType(schema, AUTO) as UnionType).isWrapped());
    }
    await roundTrip(["int", "double"], { double: 1 });
    // One such union does not affect the others.
    await roundTrip({
      type: "record",
      name: "O",
      fields: [
        { name: "a", type: ["int", "double"] },
        { name: "b", type: ["null", "int"] },
      ],
    }, { a: { int: 1 }, b: 2 });
  });

  it("refuses ambiguous unions with never", async () => {
    const never = { wrapUnions: "never" } as const;
    for (const schema of AMBIGUOUS) {
      assertThrows(
        () => createType(schema, never),
        Error,
        "have values that look the same in JavaScript",
      );
    }
    await roundTrip(["null", "int"], 5, never);
    // The fields of a record are not looked at before they are needed.
    const record = createType({
      type: "record",
      name: "O",
      fields: [{ name: "a", type: ["int", "double"] }],
    }, never);
    assertThrows(
      () => record.toSyncBuffer({ a: 1 }),
      Error,
      "have values that look the same in JavaScript",
    );
  });

  it("reports a value of no branch once", () => {
    const type = createType(["null", "string"], AUTO);
    const errors: unknown[] = [];
    const errorHook = (path: string[], value: unknown, failed: unknown) =>
      void errors.push([path, value, failed]);
    assert(!type.isValid(5, { errorHook }));
    assertEquals(errors, [[[], 5, type]]);
  });

  it(
    "does not give null and undefined to a type from elsewhere",
    forEachCodegen(async () => {
      for (const empty of [null, undefined]) {
        /** Accepts everything, and writes nothing for what is not a string. */
        class Lenient extends StringType {
          override check(): boolean {
            return true;
          }
          override writeSyncUnchecked(
            tap: SyncWritableTapLike,
            value: string,
          ): void {
            if (typeof value === "string") {
              super.writeSyncUnchecked(tap, value);
            }
          }
          override async writeUnchecked(
            tap: WritableTapLike,
            value: string,
          ): Promise<void> {
            if (typeof value === "string") {
              await super.writeUnchecked(tap, value);
            }
          }
        }
        for (const validate of [true, false]) {
          const union = createType([new Lenient()], { ...AUTO, validate });
          assert(!union.isValid(empty));
          assertThrows(() => union.toSyncBuffer(empty), ValidationError);
          await assertRejects(() => union.toBuffer(empty), ValidationError);
          const record = createType({
            type: "record",
            name: "O",
            fields: [{ name: "a", type: [new Lenient()] }],
          }, { ...AUTO, validate });
          const value = { a: empty };
          assertThrows(() => record.toSyncBuffer(value), ValidationError);
          await assertRejects(() => record.toBuffer(value), ValidationError);
        }
      }
    }),
  );

  it("refuses other values", () => {
    assertThrows(
      () => createType(["null", "int"], { wrapUnions: true as never }),
      TypeError,
      'wrapUnions must be "always", "auto" or "never", got true',
    );
  });

  it("refuses other values for schemas without a union too", () => {
    const options = { wrapUnions: "autos" as never };
    const message = 'wrapUnions must be "always", "auto" or "never", got autos';
    const file = new ArrayBuffer(0);
    const target = new SyncInMemoryWritableBuffer(new ArrayBuffer(100));
    for (
      const call of [
        () => createType("string", options),
        // A file is not blamed for it, as with errors in its schema.
        () => AvroReader.fromBuffer(file, options),
        () => SyncAvroReader.fromBuffer(file, options),
        () =>
          AvroWriter.toStream(new WritableStream(), {
            schema: "string",
            ...options,
          }),
        () => SyncAvroWriter.toBuffer(target, { schema: "string", ...options }),
      ]
    ) {
      assertThrows(call, TypeError, message);
    }
    assertThrows(
      () => new UnionType({ types: [createType("null")], ...options }),
      TypeError,
      message,
    );
  });

  it("does not guess the values of types from elsewhere", async () => {
    class Custom extends StringType {}
    const custom = new Custom() as Type;
    assert((createType([custom, "int"], AUTO) as UnionType).isWrapped());
    await roundTrip(["null", custom], "a");
    await roundTrip([custom], "a");
    assert(!createType(["null", custom], AUTO).isValid(5));
    await forEachCodegen(async () => {
      for (const union of [["null", custom], [custom, "null"]]) {
        const schema = {
          type: "record",
          name: "O",
          fields: [{ name: "a", type: union }],
        };
        const type = createType(schema, AUTO);
        for (const value of [{ a: null }, { a: "a" }]) {
          const buffer = type.toSyncBuffer(value);
          assertEquals(await type.toBuffer(value), buffer);
          assertEquals(type.fromSyncBuffer(buffer), value);
          assertEquals(await type.fromBuffer(buffer), value);
        }
        const missing = { a: undefined };
        assertThrows(() => type.toSyncBuffer(missing), ValidationError);
        await assertRejects(() => type.toBuffer(missing), ValidationError);
      }
    })();
    assert(!createType([custom], AUTO).isValid(null));
    assert(!createType([custom], AUTO).isValid(undefined));
  });

  it("makes random values without wrappers", () => {
    const type = createType(["null", "int"], AUTO);
    for (let i = 0; i < 50; i++) {
      const value = type.random();
      assert(value === null || typeof value === "number");
    }
  });

  it("compares values of different branches by their order", () => {
    const type = createType(["null", "int", "string"], AUTO);
    assertEquals(type.compare("a", 5), 1);
    assertEquals(type.compare(null, 5), -1);
    assertEquals(type.compare(7, 5), 1);
  });
});

describe("defaults of unions without wrappers", () => {
  it("are filled in without wrappers, and written the same", () => {
    const field = (name: string, type: unknown, value: unknown) => ({
      name,
      type,
      default: value,
    });
    const schema = {
      type: "record",
      name: "D",
      fields: [
        field("s", ["string", "null"], "x"),
        field("n", ["null", "string"], null),
        field("second", ["null", "string"], "y"),
        field("old", ["null", "string"], { string: "z" }),
        field("r", [RECORD, "null"], { a: 1 }),
        field("l", ["long", "null"], 5),
        field("exact", ["long", "null"], 2n ** 60n),
        field("b", ["bytes", "null"], "\u0001"),
        field("m", [{ type: "map", values: ["null", "long"] }, "null"], {
          k: 1,
        }),
      ],
    };
    const type = createType(schema, AUTO);
    const value = type.fromSyncBuffer(type.toSyncBuffer({}));
    assertEquals(value, {
      s: "x",
      n: null,
      second: "y",
      old: "z",
      r: { a: 1 },
      l: 5n,
      exact: 2n ** 60n,
      b: new Uint8Array([1]),
      m: new Map([["k", 1n]]),
    });
  });
});

describe("schemas of unions without wrappers", () => {
  it("are written the same", () => {
    const schema = {
      type: "record",
      name: "D",
      fields: [
        { name: "a", type: ["long", "null"], default: 5 },
        { name: "b", type: ["null", "bytes"], default: "\u0001" },
        { name: "c", type: [RECORD, "null"], default: { a: 1 } },
      ],
    };
    assertEquals(
      createType(schema, AUTO).toJSON(),
      createType(schema).toJSON(),
    );
  });
});

describe("resolving into unions without wrappers", () => {
  it(
    "reads other schemas",
    forEachCodegen(async () => {
      const read = async (
        writer: SchemaLike,
        reader: SchemaLike,
        value: unknown,
        [writerOptions, readerOptions]: ValueOptions[] = [{}, AUTO],
      ) => {
        const writerType = createType(writer, writerOptions);
        const resolver = createType(reader, readerOptions)
          .createResolver(writerType);
        const buffer = writerType.toSyncBuffer(value);
        const result = resolver.readSync(
          new DirectSyncReadableTap(new Uint8Array(buffer)),
        );
        assertEquals(await resolver.read(new ReadableTap(buffer)), result);
        return result;
      };
      assertEquals(await read("string", ["null", "string"], "a"), "a");
      assertEquals(await read("null", ["null", "string"], null), null);
      assertEquals(
        await read(["null", "int"], ["null", "long"], { int: 5 }),
        5n,
      );
      assertEquals(await read(["null", "int"], ["null", "long"], null), null);
      assertEquals(await read(["int"], "long", { int: 5 }), 5n);

      const [int, long] = [["null", "int"], ["null", "long"]];
      for (const [value, result] of [[5, 5n], [null, null]]) {
        assertEquals(await read(int, long, value, [AUTO, AUTO]), result);
        assertEquals(
          await read(int, long, value, [AUTO, {}]),
          result === null ? null : { long: result },
        );
      }
      // Each side by itself decides if it needs wrappers.
      const numbers = ["int", "double"];
      assertEquals(
        await read(["null", "int"], numbers, 5, [AUTO, AUTO]),
        { int: 5 },
      );
      assertEquals(
        await read(numbers, ["null", "double"], { int: 5 }, [AUTO, AUTO]),
        5,
      );
    }),
  );
});

describe("files with unions without wrappers", () => {
  const schema = {
    type: "record",
    name: "Row",
    fields: [
      { name: "s", type: ["null", "string"] },
      { name: "n", type: ["int", "double"] },
    ],
  };
  // The second union always needs wrappers.
  const rows = [
    { s: "a", n: { int: 1 } },
    { s: null, n: { double: 2 } },
    { s: "b", n: { int: 3 } },
  ];
  const wrapped = rows.map(({ s, n }) => ({
    s: s === null ? null : { string: s },
    n,
  }));

  it("are written and read with the option", async () => {
    const chunks: Uint8Array[] = [];
    const writer = AvroWriter.toStream(
      new WritableStream({
        write(chunk: Uint8Array) {
          chunks.push(chunk);
        },
      }),
      { schema, ...AUTO },
    );
    for (const row of rows) {
      await writer.append(row);
    }
    await writer.close();
    const bytes = new Uint8Array(
      await new Blob(chunks as BlobPart[]).arrayBuffer(),
    );

    // The file itself does not depend on it.
    assertEquals([...SyncAvroReader.fromBuffer(bytes).iterRecords()], wrapped);
    for (const readerSchema of [undefined, schema, JSON.stringify(schema)]) {
      const options = { ...AUTO, readerSchema };
      assertEquals(
        await Array.fromAsync(
          AvroReader.fromBuffer(bytes, options).iterRecords(),
        ),
        rows,
      );
      assertEquals(
        [...SyncAvroReader.fromBuffer(bytes, options).iterRecords()],
        rows,
      );
    }
    // A type keeps the options that it was made with.
    const readerSchema = createType(schema);
    assertEquals(
      [
        ...SyncAvroReader.fromBuffer(bytes, { ...AUTO, readerSchema })
          .iterRecords(),
      ],
      wrapped,
    );
    // The schema of the file also has to do without wrappers, if they are never
    // wanted, and not only the one to read it with.
    const noNumber = { ...schema, fields: schema.fields.slice(0, 1) };
    const never = { wrapUnions: "never", readerSchema: noNumber } as const;
    assertThrows(
      () => [...SyncAvroReader.fromBuffer(bytes, never).iterRecords()],
      Error,
      "have to name their type",
    );
    await assertRejects(
      () => Array.fromAsync(AvroReader.fromBuffer(bytes, never).iterRecords()),
      Error,
      "have to name their type",
    );
  });

  it("are written the same by the sync writer", () => {
    const write = (options: ValueOptions, values: unknown[]) => {
      const buffer = new ArrayBuffer(1000);
      const writer = SyncAvroWriter.toBuffer(
        new SyncInMemoryWritableBuffer(buffer),
        { schema, syncMarker: new Uint8Array(16), ...options },
      );
      values.forEach((value) => writer.append(value));
      writer.close();
      return new Uint8Array(buffer);
    };
    assertEquals(write(AUTO, rows), write({}, wrapped));
  });
});

describe("unions with a null type of the caller's own", () => {
  class CustomNull extends NullType {}

  it("accept and read null", async () => {
    const schemas: [SchemaLike, unknown[]][] = [
      [[new CustomNull()], [null]],
      [[new CustomNull(), "string"], [null, "a"]],
      [["string", new CustomNull()], [null, "a"]],
      // Next to a type whose values can be anything but null.
      [[new CustomNull(), new (class extends StringType {})()], [null, "a"]],
    ];
    for (const [schema, values] of schemas) {
      for (const wrapUnions of ["auto", "never"] as const) {
        const type = createType(schema, { wrapUnions });
        for (const value of values) {
          assert(type.isValid(value));
          const buffer = type.toSyncBuffer(value);
          assertEquals(
            new Uint8Array(await type.toBuffer(value)),
            new Uint8Array(buffer),
          );
          assertStrictEquals(type.fromSyncBuffer(buffer), value);
          assertStrictEquals(await type.fromBuffer(buffer), value);
        }
        assert(!type.isValid(undefined));
      }
    }
  });

  it("need wrappers next to a second type of that name only", () => {
    assertThrows(
      () => createType([new CustomNull(), "null"], AUTO),
      Error,
      "Duplicate union branch",
    );
  });
});

describe("kindOfType", () => {
  it("is the kind of the values of the type", () => {
    const schemas: SchemaLike[] = [
      ...ALL.map(([schema]) => schema),
      "int",
      "float",
      ENUM,
      FIXED,
      RECORD,
      logical("bytes", "decimal", { precision: 4 }),
      logical({ ...FIXED, size: 4 }, "decimal", { precision: 4 }),
      logical("string", "uuid"),
      logical({ ...FIXED, size: 16 }, "uuid"),
      logical("int", "date"),
      logical("int", "time-millis"),
      ...[
        "time-micros",
        "timestamp-millis",
        "timestamp-micros",
        "timestamp-nanos",
        "local-timestamp-millis",
        "local-timestamp-micros",
        "local-timestamp-nanos",
      ].map((name) => logical("long", name)),
    ];
    for (const schema of schemas) {
      const type = createType(schema);
      assertStrictEquals(
        kindOfType(type),
        kindOfValue(type.random()),
        JSON.stringify(schema),
      );
    }
  });
});

describe("kindOfValue", () => {
  it("tells apart what JavaScript can", () => {
    const values: [unknown, string][] = [
      [null, "null"],
      [undefined, "undefined"],
      [true, "boolean"],
      [1, "number"],
      [1n, "bigint"],
      ["", "string"],
      [new Uint8Array(), "bytes"],
      [[], "array"],
      [new Map(), "map"],
      [new Date(), "date"],
      [{}, "object"],
      [Object.create(null), "object"],
      [() => {}, "other"],
      [Symbol(), "other"],
    ];
    for (const [value, kind] of values) {
      assertStrictEquals(kindOfValue(value), kind);
    }
  });
});
