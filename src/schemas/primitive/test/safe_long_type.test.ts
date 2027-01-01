import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncAvroReader } from "../../../avro_reader_sync.ts";
import { AvroReader } from "../../../avro_reader.ts";
import { AvroWriter } from "../../../avro_writer.ts";
import * as mod from "../../../mod_no_codegen.ts";
import { SyncAvroWriter } from "../../../avro_writer_sync.ts";
import { InMemoryWritableBuffer } from "../../../serialization/buffers/in_memory_buffer.ts";
import { SyncInMemoryWritableBuffer } from "../../../serialization/buffers/in_memory_buffer_sync.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { ReadableTap, WritableTap } from "../../../serialization/tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../../serialization/tap_sync.ts";
import {
  createType,
  type SchemaLike,
  type ValueOptions,
} from "../../../type/create_type.ts";
import { getCodegen, registerCodegen } from "../../codegen/codegen.ts";
import { FunctionCodegen } from "../../codegen/function_codegen.ts";
import { ValidationError } from "../../error.ts";
import { LongType } from "../long_type.ts";
import { SafeLongType } from "../safe_long_type.ts";

const NUMBER: ValueOptions = { longEncoding: "number" };
const MAX = Number.MAX_SAFE_INTEGER;

/** Integers around each length that a long can have, and other limits. */
const INTEGERS = [
  0,
  ...Array.from({ length: 52 }, (_, i) => 2 ** (i + 1)).flatMap((n) => [
    n - 1,
    n,
    n + 1,
  ]),
  1_700_000_000_000,
  MAX - 1,
  MAX,
].flatMap((n) => n === 0 ? [n] : [n, -n]);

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

function inRecord(type: unknown): SchemaLike {
  return { type: "record", name: "R", fields: [{ name: "n", type }] };
}

describe("SafeLongType", () => {
  const type = new SafeLongType();
  const bigint = new LongType();

  it("has the same data as a bigint long", async () => {
    for (const value of INTEGERS) {
      const buffer = bigint.toSyncBuffer(BigInt(value));
      const bytes = new Uint8Array(buffer);
      assertEquals(new Uint8Array(type.toSyncBuffer(value)), bytes);
      assertEquals(type.fromSyncBuffer(buffer), value);
      assertEquals(await type.read(new ReadableTap(buffer)), value);
      assertEquals(type.readSync(new SyncReadableTap(buffer)), value);

      const written = new ArrayBuffer(bytes.length);
      await type.write(new WritableTap(written), value);
      assertEquals(new Uint8Array(written), bytes);
      const syncWritten = new ArrayBuffer(bytes.length);
      type.writeSync(new SyncWritableTap(syncWritten), value);
      assertEquals(new Uint8Array(syncWritten), bytes);
    }
  });

  it("refuses to read a long that is not exact as a number", async () => {
    for (
      const value of [
        BigInt(MAX) + 1n,
        -BigInt(MAX) - 1n,
        2n ** 63n - 1n,
        -(2n ** 63n),
      ]
    ) {
      const message = `long value ${value} is outside the safe integer range`;
      const buffer = bigint.toSyncBuffer(value);
      await forEachCodegen(async () => {
        const record = createType(inRecord("long"), NUMBER);
        for (const type of [new SafeLongType(), record]) {
          for (
            const read of [
              () => type.fromSyncBuffer(buffer),
              () => type.readSync(new SyncReadableTap(buffer)),
            ]
          ) {
            assertThrows(read, RangeError, message);
          }
          await assertRejects(
            () => type.read(new ReadableTap(buffer)),
            RangeError,
            message,
          );
        }
      })();
    }
  });

  it("reports the path and value of anything else", () => {
    const calls: unknown[][] = [];
    const path = ["a"];
    const hook = (...call: unknown[]) => void calls.push(call);
    assert(type.check(5, hook, path));
    assertEquals(calls, []);
    assert(!type.check(0.5, hook, path));
    path.pop();
    assertEquals(calls, [[["a"], 0.5, type]]);
  });

  it(
    "refuses to write anything else",
    forEachCodegen(() => {
      const unchecked = new SafeLongType(false);
      const record = createType(inRecord("long"), NUMBER);
      for (const value of [MAX + 1, -MAX - 1, 0.5, NaN, Infinity, 1n, "1"]) {
        assert(!type.isValid(value));
        assertThrows(() => type.toSyncBuffer(value as never), ValidationError);
        assertThrows(() => record.toSyncBuffer({ n: value }), ValidationError);
        assertThrows(
          () => type.cloneFromValue(value === 1n ? 2n ** 60n : value),
          ValidationError,
        );
        assertThrows(() => unchecked.toSyncBuffer(value as never), RangeError);
      }
    }),
  );

  it("refuses values it could not read back without validation too", async () => {
    const type = new SafeLongType(false);
    const buffer = new ArrayBuffer(20);
    for (const value of [2 ** 53, -(2 ** 53), 1.5, NaN]) {
      const message = `Value ${value} is not a safe integer`;
      for (
        const write of [
          () => type.toBuffer(value),
          () => type.write(new WritableTap(buffer), value),
        ]
      ) {
        await assertRejects(write, RangeError, message);
      }
      for (
        const write of [
          () => type.toSyncBuffer(value),
          () => type.writeSync(new SyncWritableTap(buffer), value),
        ]
      ) {
        assertThrows(write, RangeError, message);
      }
    }
  });

  it("clones numbers and bigints, without -0", () => {
    assertEquals(type.cloneFromValue(5), 5);
    assertEquals(type.cloneFromValue(5n), 5);
    assertEquals(Object.is(type.cloneFromValue(-0), 0), true);
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(-0)), 0);
  });

  it("compares, skips and makes values", async () => {
    assertEquals([type.compare(1, 2), type.compare(2, 1), type.compare(1, 1)], [
      -1,
      1,
      0,
    ]);
    assert(type.isValid(type.random()));
    const [low, high] = [type.toSyncBuffer(-500), type.toSyncBuffer(500)];
    assertEquals(
      type.matchSync(new SyncReadableTap(low), new SyncReadableTap(high)),
      -1,
    );
    assertEquals(
      await type.match(new ReadableTap(low), new ReadableTap(high)),
      -1,
    );
    const tap = new DirectSyncReadableTap(new Uint8Array(high));
    type.skipSync(tap);
    assertEquals(tap.pos, high.byteLength);
    const asyncTap = new ReadableTap(high);
    await type.skip(asyncTap);
    assertEquals(asyncTap.getPos(), high.byteLength);
  });
});

describe("longEncoding", () => {
  it("is bigint by default", () => {
    assertInstanceOf(createType("long"), LongType);
    assertInstanceOf(createType("long", { longEncoding: "bigint" }), LongType);
    assertInstanceOf(createType("long", NUMBER), SafeLongType);
    assertEquals(mod.SafeLongType, SafeLongType);
    const options = { longEncoding: "string" as never };
    for (
      const call of [
        () => createType("long", options),
        // Also where there is no long, and without blaming a file for it.
        () => createType("int", options),
        () => AvroReader.fromBuffer(new ArrayBuffer(0), options),
        () => SyncAvroReader.fromBuffer(new ArrayBuffer(0), options),
      ]
    ) {
      assertThrows(
        call,
        TypeError,
        'longEncoding must be "bigint" or "number", got string',
      );
    }
  });

  it(
    "works in other types",
    forEachCodegen(() => {
      const schema = {
        type: "record",
        name: "O",
        fields: [
          { name: "a", type: "long" },
          { name: "b", type: { type: "array", items: "long" } },
          { name: "c", type: { type: "map", values: "long" } },
          { name: "d", type: ["null", "long"] },
          { name: "e", type: "long", default: 7 },
        ],
      };
      const value = { a: -5, b: [1, MAX], c: new Map([["k", 3]]), e: 7 };
      for (const validate of [true, false]) {
        const type = createType(schema, { ...NUMBER, validate });
        const wrapped = { ...value, d: { long: 2 ** 40 } };
        assertEquals(type.fromSyncBuffer(type.toSyncBuffer(wrapped)), wrapped);
        assertThrows(() => type.toSyncBuffer({ ...wrapped, a: 0.5 }));
        assertThrows(() => type.toSyncBuffer({ ...wrapped, d: { long: 1n } }));
        const plain = createType(schema, {
          ...NUMBER,
          wrapUnions: "auto",
          validate,
        });
        const unwrapped = { a: 1, b: [], c: new Map(), d: 2 ** 40 };
        assertEquals(plain.fromSyncBuffer(plain.toSyncBuffer(unwrapped)), {
          ...unwrapped,
          e: 7,
        });
      }
      assertEquals(
        createType(schema, NUMBER).toJSON(),
        createType(schema).toJSON(),
      );
    }),
  );

  it("works for the defaults and the values of unions", () => {
    const withDefault = (value: number) => {
      const field = { name: "u", type: ["long", "double"], default: value };
      const schema = { type: "record", name: "R", fields: [field] };
      const type = createType(schema as SchemaLike, NUMBER);
      return type.fromSyncBuffer(type.toSyncBuffer({}));
    };
    assertEquals(withDefault(5), { u: { long: 5 } });
    // Not the double that this could also be.
    assertThrows(() => withDefault(2 ** 53), ValidationError);

    const type = createType(["long", "string"], {
      ...NUMBER,
      wrapUnions: "never",
    });
    for (const value of [5, "x"]) {
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    }
  });

  it("leaves logical types as they are", () => {
    for (
      const logicalType of [
        "time-micros",
        "timestamp-millis",
        "timestamp-micros",
        "timestamp-nanos",
        "local-timestamp-millis",
        "local-timestamp-micros",
        "local-timestamp-nanos",
      ]
    ) {
      const schema = { type: "long", logicalType };
      const type = createType(schema, NUMBER);
      assertEquals(type.constructor, createType(schema).constructor);
      assertEquals(type.toJSON(), schema);
      const value = type.random();
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    }
    const micros = { type: "long", logicalType: "timestamp-micros" };
    const type = createType(micros, NUMBER);
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(2n ** 60n)), 2n ** 60n);
    const millis = createType(
      { type: "long", logicalType: "timestamp-millis" },
      NUMBER,
    );
    const date = new Date(5);
    assertEquals(millis.fromSyncBuffer(millis.toSyncBuffer(date)), date);
    // One that is not known is just a long.
    const unknown = { type: "long", logicalType: "unknown" };
    assertInstanceOf(createType(unknown, NUMBER), SafeLongType);
  });

  it(
    "resolves to and from other numbers",
    forEachCodegen(async () => {
      const read = async (
        [writer, writerOptions]: [string, ValueOptions?],
        [reader, readerOptions]: [string, ValueOptions?],
        n: unknown,
      ) => {
        const writerType = createType(inRecord(writer), writerOptions);
        const resolver = createType(inRecord(reader), readerOptions)
          .createResolver(writerType);
        const buffer = writerType.toSyncBuffer({ n });
        const result = resolver.readSync(
          new DirectSyncReadableTap(new Uint8Array(buffer)),
        ) as { n: unknown };
        assertEquals(await resolver.read(new ReadableTap(buffer)), result);
        return result.n;
      };
      assertEquals(await read(["int"], ["long", NUMBER], 5), 5);
      assertEquals(await read(["long"], ["long", NUMBER], 5n), 5);
      assertEquals(await read(["long", NUMBER], ["long", NUMBER], 5), 5);
      assertEquals(await read(["long", NUMBER], ["long"], 5), 5n);
      assertEquals(await read(["long", NUMBER], ["double"], 5), 5);
      assertEquals(
        await read(["long", NUMBER], ["float"], 2 ** 24 + 1),
        2 ** 24,
      );
      await assertRejects(
        () => read(["long"], ["long", NUMBER], 2n ** 60n),
        RangeError,
      );
      // Another writer had no such limit, whatever this one is told.
      const record = createType(inRecord("long"), NUMBER);
      const unsafe = new Uint8Array(
        createType(inRecord("long")).toSyncBuffer({ n: 2n ** 60n }),
      );
      assertThrows(
        () =>
          record.createResolver(createType(inRecord("long"), NUMBER))
            .readSync(new DirectSyncReadableTap(unsafe)),
        RangeError,
      );
      assertThrows(() =>
        createType("long", NUMBER).createResolver(createType("string"))
      );
    }),
  );

  it("works for files", async () => {
    const schema = inRecord("long");
    const rows = [{ n: 1 }, { n: 2 ** 45 }];
    const syncMarker = new Uint8Array(16);
    const options = { schema, syncMarker, ...NUMBER };
    const buffer = new ArrayBuffer(1000);
    const writer = SyncAvroWriter.toBuffer(
      new SyncInMemoryWritableBuffer(buffer),
      options,
    );
    const asyncBuffer = new ArrayBuffer(1000);
    const asyncWriter = AvroWriter.toBuffer(
      new InMemoryWritableBuffer(asyncBuffer),
      options,
    );
    for (const row of rows) {
      writer.append(row);
      await asyncWriter.append(row);
    }
    writer.close();
    await asyncWriter.close();
    assertEquals(new Uint8Array(asyncBuffer), new Uint8Array(buffer));

    const bytes = new Uint8Array(
      buffer,
      0,
      new Uint8Array(buffer).findLastIndex((b) => b !== 0) + 17,
    );
    assertEquals(
      [...SyncAvroReader.fromBuffer(bytes, NUMBER).iterRecords()],
      rows,
    );
    assertEquals(
      await Array.fromAsync(AvroReader.fromBuffer(bytes, NUMBER).iterRecords()),
      rows,
    );
    assertEquals(
      [...SyncAvroReader.fromBuffer(bytes).iterRecords()],
      rows.map(({ n }) => ({ n: BigInt(n) })),
    );
  });
});
