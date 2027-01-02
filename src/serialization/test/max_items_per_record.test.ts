import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../../avro_reader.ts";
import { SyncAvroReader } from "../../avro_reader_sync.ts";
import {
  AvroFileParser,
  type AvroFileParserOptions,
} from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import { DirectSyncReadableTap } from "../direct_tap_sync.ts";
import { createType } from "../../type/create_type.ts";
import {
  avroString,
  headerBytes,
  SYNC,
  varint,
} from "../container/test/container_fixtures.ts";

type ParserOptions = Pick<
  AvroFileParserOptions,
  "maxItemsPerRecord" | "readerSchema"
>;

const NULL_ARRAY = { type: "array", items: "null" } as const;
const NULL_MAP = { type: "map", values: "null" } as const;

/** A container file with `schema` and one block holding the given records. */
function fileBytes(schema: unknown, recordPayloads: number[][]): Uint8Array {
  const header = headerBytes([["avro.schema", JSON.stringify(schema)]]);
  const data = recordPayloads.flat();
  // A block is its record count, its size in bytes, the records, and the sync
  // marker.
  const block = [
    ...varint(recordPayloads.length),
    ...varint(data.length),
    ...data,
    ...SYNC,
  ];
  return Uint8Array.from([...header, ...block]);
}

/**
 * An encoded array of nulls, with one block for each of `counts`.
 *
 * An array is a series of blocks, each a count followed by that many items, and
 * ends with a count of 0. A null takes no bytes, so only the counts are left.
 */
function nullArrayBytes(...counts: number[]): number[] {
  return [...counts.flatMap((count) => varint(count)), 0];
}

function nulls(count: number): null[] {
  return Array<null>(count).fill(null);
}

async function collectAsync(
  bytes: Uint8Array,
  options?: ParserOptions,
): Promise<unknown[]> {
  const records: unknown[] = [];
  for await (
    const record of new AvroFileParser(bytes, options).iterRecords()
  ) {
    records.push(record);
  }
  return records;
}

function collectSync(
  bytes: Uint8Array,
  options?: ParserOptions,
): unknown[] {
  return Array.from(new SyncAvroFileParser(bytes, options).iterRecords());
}

/** Checks that both parsers read `expected`, and agree with each other. */
async function assertBothRead(
  bytes: Uint8Array,
  options: ParserOptions | undefined,
  expected: unknown[],
): Promise<void> {
  const records = await collectAsync(bytes, options);
  assertEquals(collectSync(bytes, options), records);
  assertEquals(records, expected);
}

/**
 * Checks that both parsers yield the records in `before`, then refuse the next
 * one for having more than `limit` items.
 */
async function assertBothRefuse(
  bytes: Uint8Array,
  options: ParserOptions,
  limit: number,
  before: unknown[] = [],
): Promise<void> {
  const message =
    `Record has more than maxItemsPerRecord (${limit}) array items and map entries`;
  const records = new AvroFileParser(bytes, options).iterRecords();
  const syncRecords = new SyncAvroFileParser(bytes, options).iterRecords();
  for (const value of before) {
    assertEquals(await records.next(), { done: false, value });
    assertEquals(syncRecords.next(), { done: false, value });
  }
  await assertRejects(() => records.next(), RangeError, message);
  assertThrows(() => syncRecords.next(), RangeError, message);
}

/** Checks that both parsers refuse a record without a limit being set. */
async function assertBothRefuseByDefault(
  bytes: Uint8Array,
  options?: ParserOptions,
): Promise<void> {
  const message = "values in array items that take no bytes";
  await assertRejects(() => collectAsync(bytes, options), RangeError, message);
  assertThrows(() => collectSync(bytes, options), RangeError, message);
}

/** Reads a file of null arrays with both parsers, returning their lengths. */
async function nullArrayLengths(
  bytes: Uint8Array,
  options?: ParserOptions,
): Promise<number[][]> {
  const lengths = (records: unknown[]) =>
    records.map((record) => (record as null[]).length);
  return [
    lengths(await collectAsync(bytes, options)),
    lengths(collectSync(bytes, options)),
  ];
}

describe("without maxItemsPerRecord", () => {
  const MILLION = 1_000_000;

  it("reads an array of 10 million nulls", async () => {
    const bytes = fileBytes(NULL_ARRAY, [nullArrayBytes(10 * MILLION)]);
    assertEquals(await nullArrayLengths(bytes), [[10 * MILLION], [
      10 * MILLION,
    ]]);
  });

  it("refuses an array of 11 million nulls", async () => {
    await assertBothRefuseByDefault(
      fileBytes(NULL_ARRAY, [nullArrayBytes(11 * MILLION)]),
    );
  });

  it("adds nulls up over the blocks of an array", async () => {
    await assertBothRefuseByDefault(
      fileBytes(NULL_ARRAY, [nullArrayBytes(6 * MILLION, 6 * MILLION)]),
    );
  });

  it("starts the count again for each record", async () => {
    const record = nullArrayBytes(6 * MILLION);
    assertEquals(
      await nullArrayLengths(fileBytes(NULL_ARRAY, [record, record])),
      [
        [6 * MILLION, 6 * MILLION],
        [6 * MILLION, 6 * MILLION],
      ],
    );
  });

  /** An array whose items are records of `count` null fields. */
  const nullRecords = (count: number) => ({
    type: "array",
    items: {
      type: "record",
      name: "Empty",
      fields: Array.from({ length: count }, (_, i) => ({
        name: `f${i}`,
        type: "null",
      })),
    },
  });

  it("counts a record of nulls as itself and its fields", async () => {
    // Each makes 20 values, so half a million make 10 million.
    const schema = nullRecords(19);
    const atLimit = fileBytes(schema, [nullArrayBytes(MILLION / 2)]);
    assertEquals(await nullArrayLengths(atLimit), [[MILLION / 2], [
      MILLION / 2,
    ]]);
    await assertBothRefuseByDefault(
      fileBytes(schema, [nullArrayBytes(MILLION / 2 + 1)]),
    );
  });

  it("counts fields that readerSchema adds to an empty record", async () => {
    const reader = nullRecords(19);
    for (const field of reader.items.fields) {
      Object.assign(field, { default: null });
    }
    await assertBothRefuseByDefault(
      fileBytes(nullRecords(0), [nullArrayBytes(MILLION / 2 + 1)]),
      { readerSchema: reader },
    );
  });

  it("counts what is in the defaults that readerSchema adds", async () => {
    const nested = nullRecords(18).items;
    const value = Object.fromEntries(
      nested.fields.map(({ name }) => [name, null]),
    );
    const reader = nullRecords(0);
    Object.assign(reader.items, {
      fields: [{
        name: "nested",
        type: { ...nested, name: "Nested" },
        default: value,
      }],
    });
    // The item, the record in it, and 18 nulls are 20 values.
    await assertBothRefuseByDefault(
      fileBytes(nullRecords(0), [nullArrayBytes(MILLION / 2 + 1)]),
      { readerSchema: reader },
    );
  });

  it("does not allow more nulls in a larger file", async () => {
    const schema = {
      type: "record",
      name: "Padded",
      fields: [
        { name: "nulls", type: NULL_ARRAY },
        { name: "padding", type: "bytes" },
      ],
    };
    const padding = new Array(MILLION).fill(0);
    await assertBothRefuseByDefault(
      fileBytes(schema, [[
        ...nullArrayBytes(10 * MILLION + 1),
        ...varint(padding.length),
        ...padding,
      ]]),
    );
  });

  it("does not limit records that contain themselves", () => {
    const type = createType({
      type: "record",
      name: "Tree",
      fields: [
        { name: "children", type: { type: "array", items: "Tree" } },
        { name: "nothing", type: "null" },
      ],
    });
    const value = {
      children: [{ children: [], nothing: null }],
      nothing: null,
    };
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });

  it("does not limit nulls in a dropped field", async () => {
    const field = (name: string, type: unknown) => ({ name, type });
    const record = (...fields: unknown[]) => ({
      type: "record",
      name: "R",
      fields,
    });
    const keep = field("keep", "int");
    // They are skipped in one step, so they take no time and no memory.
    const bytes = fileBytes(record(field("drop", NULL_ARRAY), keep), [
      [...nullArrayBytes(11 * MILLION), ...varint(7)],
    ]);
    const options = {
      readerSchema: record(keep) as ParserOptions["readerSchema"],
    };
    assertEquals(await collectAsync(bytes, options), [{ keep: 7 }]);
    assertEquals(collectSync(bytes, options), [{ keep: 7 }]);
  });

  it("allows more when maxItemsPerRecord does", async () => {
    const bytes = fileBytes(NULL_ARRAY, [nullArrayBytes(11 * MILLION)]);
    const options = { maxItemsPerRecord: 11 * MILLION };
    assertEquals(await nullArrayLengths(bytes, options), [[11 * MILLION], [
      11 * MILLION,
    ]]);
  });

  it("still applies when maxItemsPerRecord is lower", async () => {
    // Half a million items are allowed, but not the 20 values in each.
    await assertBothRefuseByDefault(
      fileBytes(nullRecords(19), [nullArrayBytes(MILLION / 2 + 1)]),
      { maxItemsPerRecord: MILLION },
    );
  });

  it("does not limit nulls in a block that is skipped by its size", () => {
    // A negative count is followed by the block's size, which is 0 here.
    const bytes = Uint8Array.from([...varint(-11 * MILLION), 0, 0]);
    const tap = new DirectSyncReadableTap(bytes);
    createType(NULL_ARRAY).skipSync(tap);
    assertEquals(tap.pos, bytes.length);
  });

  it("refuses too many nulls in fromSyncBuffer", () => {
    const data = Uint8Array.from(nullArrayBytes(11 * MILLION));
    assertThrows(
      () => createType(NULL_ARRAY).fromSyncBuffer(data.buffer),
      RangeError,
      "values in array items that take no bytes",
    );
  });

  it("does not limit items that take up space", () => {
    // The count, one byte for each boolean, and the 0 that ends the array.
    const count = 11 * MILLION;
    const prefix = varint(count);
    const data = new Uint8Array(prefix.length + count + 1);
    data.set(prefix);
    const type = createType({ type: "array", items: "boolean" });
    assertEquals((type.fromSyncBuffer(data.buffer) as boolean[]).length, count);
  });
});

describe("maxItemsPerRecord", () => {
  it("refuses an array of nulls claiming far more items", async () => {
    // Large enough for a 3-byte count, small enough to be harmless if the limit
    // is ever checked too late.
    const bytes = fileBytes(NULL_ARRAY, [nullArrayBytes(100_000)]);
    await assertBothRefuse(bytes, { maxItemsPerRecord: 1000 }, 1000);
  });

  it("accepts exactly the limit and refuses one more", async () => {
    await assertBothRead(
      fileBytes(NULL_ARRAY, [nullArrayBytes(3)]),
      { maxItemsPerRecord: 3 },
      [nulls(3)],
    );
    await assertBothRefuse(
      fileBytes(NULL_ARRAY, [nullArrayBytes(4)]),
      { maxItemsPerRecord: 3 },
      3,
    );
  });

  it("adds the count up over several blocks of one array", async () => {
    await assertBothRead(
      fileBytes(NULL_ARRAY, [nullArrayBytes(2, 2)]),
      { maxItemsPerRecord: 4 },
      [nulls(4)],
    );
    await assertBothRefuse(
      fileBytes(NULL_ARRAY, [nullArrayBytes(2, 2)]),
      { maxItemsPerRecord: 3 },
      3,
    );
  });

  it("adds the count up over two arrays in one record", async () => {
    const schema = {
      type: "record",
      name: "TwoArrays",
      fields: [
        { name: "a", type: { type: "array", items: "null" } },
        { name: "b", type: { type: "array", items: "null" } },
      ],
    };
    const payload = [...nullArrayBytes(2), ...nullArrayBytes(2)];
    await assertBothRead(fileBytes(schema, [payload]), {
      maxItemsPerRecord: 4,
    }, [{ a: nulls(2), b: nulls(2) }]);
    await assertBothRefuse(fileBytes(schema, [payload]), {
      maxItemsPerRecord: 3,
    }, 3);
  });

  it("adds the count up over nested arrays", async () => {
    const schema = {
      type: "array",
      items: { type: "array", items: "null" },
    };
    // The outer array: a count of 2, two inner arrays of 3 nulls, and the
    // count of 0 that ends it. That is 2 outer items and 6 inner ones.
    const payload = [
      ...varint(2),
      ...nullArrayBytes(3),
      ...nullArrayBytes(3),
      0,
    ];
    await assertBothRead(fileBytes(schema, [payload]), {
      maxItemsPerRecord: 8,
    }, [[nulls(3), nulls(3)]]);
    await assertBothRefuse(fileBytes(schema, [payload]), {
      maxItemsPerRecord: 7,
    }, 7);
  });

  it("counts map entries", async () => {
    // A map is laid out like an array, with a key before each value. The values
    // are nulls, so an entry is only its key.
    const entries = ["a", "b", "c"].flatMap((key) => avroString(key));
    const payload = [...varint(3), ...entries, 0];
    const expected = [
      new Map<string, null>([
        ["a", null],
        ["b", null],
        ["c", null],
      ]),
    ];
    await assertBothRead(fileBytes(NULL_MAP, [payload]), {
      maxItemsPerRecord: 3,
    }, expected);
    await assertBothRefuse(fileBytes(NULL_MAP, [payload]), {
      maxItemsPerRecord: 2,
    }, 2);
  });

  it("shares one count between arrays and maps", async () => {
    const schema = {
      type: "array",
      items: {
        type: "record",
        name: "Entry",
        fields: [{ name: "tags", type: NULL_MAP }],
      },
    };
    // One map with 2 entries: the count, two keys with null values, and the 0
    // that ends it.
    const map = [...varint(2), ...avroString("a"), ...avroString("b"), 0];
    // An array of 2 records, each holding that map: 2 items and 4 entries.
    const bytes = fileBytes(schema, [[...varint(2), ...map, ...map, 0]]);
    const tags = new Map([["a", null], ["b", null]]);
    await assertBothRead(
      bytes,
      { maxItemsPerRecord: 6 },
      [[{ tags }, { tags }]],
    );
    await assertBothRefuse(bytes, { maxItemsPerRecord: 5 }, 5);
  });

  it("starts the count again for each record", async () => {
    const bytes = fileBytes(NULL_ARRAY, [
      nullArrayBytes(3),
      nullArrayBytes(3),
    ]);
    await assertBothRead(bytes, { maxItemsPerRecord: 3 }, [
      nulls(3),
      nulls(3),
    ]);
    const overSecond = fileBytes(NULL_ARRAY, [
      nullArrayBytes(3),
      nullArrayBytes(4),
    ]);
    await assertBothRefuse(overSecond, { maxItemsPerRecord: 3 }, 3, [
      nulls(3),
    ]);
  });

  it("imposes no limit when the option is not given", async () => {
    await assertBothRead(
      fileBytes(NULL_ARRAY, [nullArrayBytes(10)]),
      undefined,
      [nulls(10)],
    );
  });

  it("counts negative, size-prefixed block counts", async () => {
    // A block's count may be negative, and then the size of its items in bytes
    // comes before them. Here: 4 nulls, taking 0 bytes, and the 0 that ends the
    // array.
    const arrayPayload = [...varint(-4), ...varint(0), 0];
    await assertBothRead(fileBytes(NULL_ARRAY, [arrayPayload]), {
      maxItemsPerRecord: 4,
    }, [nulls(4)]);
    await assertBothRefuse(fileBytes(NULL_ARRAY, [arrayPayload]), {
      maxItemsPerRecord: 3,
    }, 3);

    const entries = ["a", "b", "c"].flatMap((key) => avroString(key));
    // The same for a map: 3 entries, their size, the entries, and the final 0.
    const mapPayload = [
      ...varint(-3),
      ...varint(entries.length),
      ...entries,
      0,
    ];
    const expected = [
      new Map<string, null>([
        ["a", null],
        ["b", null],
        ["c", null],
      ]),
    ];
    await assertBothRead(fileBytes(NULL_MAP, [mapPayload]), {
      maxItemsPerRecord: 3,
    }, expected);
    await assertBothRefuse(fileBytes(NULL_MAP, [mapPayload]), {
      maxItemsPerRecord: 2,
    }, 2);
  });

  it("refuses a dropped field holding a huge null array", async () => {
    const writerSchema = {
      type: "record",
      name: "DropArray",
      fields: [
        { name: "items", type: { type: "array", items: "null" } },
        { name: "keep", type: "int" },
      ],
    };
    const readerSchema = {
      type: "record",
      name: "DropArray",
      fields: [{ name: "keep", type: "int" }],
    };
    await assertBothRead(
      fileBytes(writerSchema, [[...nullArrayBytes(3), ...varint(7)]]),
      { readerSchema, maxItemsPerRecord: 3 },
      [{ keep: 7 }],
    );
    await assertBothRefuse(
      fileBytes(writerSchema, [
        [...nullArrayBytes(100_000), ...varint(7)],
      ]),
      { readerSchema, maxItemsPerRecord: 1000 },
      1000,
    );
  });

  it("refuses a dropped field holding a size-prefixed null array", async () => {
    const writerSchema = {
      type: "record",
      name: "DropSizedArray",
      fields: [
        { name: "items", type: { type: "array", items: "null" } },
        { name: "keep", type: "int" },
      ],
    };
    const readerSchema = {
      type: "record",
      name: "DropSizedArray",
      fields: [{ name: "keep", type: "int" }],
    };
    // `items`: a block of 3 nulls with its size of 0 bytes, then the 0 that ends
    // the array. `keep`: 7.
    const payload = [...varint(-3), ...varint(0), 0, ...varint(7)];
    await assertBothRead(fileBytes(writerSchema, [payload]), {
      readerSchema,
      maxItemsPerRecord: 3,
    }, [{ keep: 7 }]);
    await assertBothRefuse(fileBytes(writerSchema, [payload]), {
      readerSchema,
      maxItemsPerRecord: 2,
    }, 2);
  });

  it("counts items nested in a dropped field, unless skipped by size", async () => {
    const writerSchema = {
      type: "record",
      name: "DropNested",
      fields: [
        { name: "items", type: { type: "array", items: NULL_ARRAY } },
        { name: "keep", type: "int" },
      ],
    };
    const readerSchema = {
      type: "record",
      name: "DropNested",
      fields: [{ name: "keep", type: "int" }],
    };
    // Two arrays of 3 nulls: 2 outer items and 6 inner ones. In the records
    // below, a 0 ends the outer array, and 7 is the value of `keep`.
    const inner = [...nullArrayBytes(3), ...nullArrayBytes(3)];
    const plain = fileBytes(writerSchema, [
      [...varint(2), ...inner, 0, ...varint(7)],
    ]);
    await assertBothRead(plain, { readerSchema, maxItemsPerRecord: 8 }, [
      { keep: 7 },
    ]);
    await assertBothRefuse(plain, { readerSchema, maxItemsPerRecord: 7 }, 7);

    // Skipped whole by its byte size, so only the 2 outer items count.
    const sized = fileBytes(writerSchema, [
      [...varint(-2), ...varint(inner.length), ...inner, 0, ...varint(7)],
    ]);
    await assertBothRead(sized, { readerSchema, maxItemsPerRecord: 2 }, [
      { keep: 7 },
    ]);
    await assertBothRefuse(sized, { readerSchema, maxItemsPerRecord: 1 }, 1);
  });

  it("counts a dropped map field, plain and size-prefixed", async () => {
    const writerSchema = {
      type: "record",
      name: "DropMap",
      fields: [
        { name: "entries", type: { type: "map", values: "null" } },
        { name: "keep", type: "int" },
      ],
    };
    const readerSchema = {
      type: "record",
      name: "DropMap",
      fields: [{ name: "keep", type: "int" }],
    };
    const entries = ["a", "b", "c"].flatMap((key) => avroString(key));
    // `entries`: a count of 3, the entries, and the 0 that ends the map.
    // `keep`: 7.
    const plain = [...varint(3), ...entries, 0, ...varint(7)];
    await assertBothRead(fileBytes(writerSchema, [plain]), {
      readerSchema,
      maxItemsPerRecord: 3,
    }, [{ keep: 7 }]);
    await assertBothRefuse(fileBytes(writerSchema, [plain]), {
      readerSchema,
      maxItemsPerRecord: 2,
    }, 2);

    // The same, with a negative count and the size of the entries in bytes.
    const sized = [
      ...varint(-3),
      ...varint(entries.length),
      ...entries,
      0,
      ...varint(7),
    ];
    await assertBothRead(fileBytes(writerSchema, [sized]), {
      readerSchema,
      maxItemsPerRecord: 3,
    }, [{ keep: 7 }]);
    await assertBothRefuse(fileBytes(writerSchema, [sized]), {
      readerSchema,
      maxItemsPerRecord: 2,
    }, 2);
  });

  it("refuses a block before reading any of its items", async () => {
    // The block claims 4 ints but holds none, so reading even one item would
    // fail with a ReadBufferError instead of the limit's error.
    const payload = varint(4);
    const intArray = { type: "array", items: "int" };
    await assertBothRefuse(
      fileBytes(intArray, [payload]),
      { maxItemsPerRecord: 3 },
      3,
    );

    // The same for a field that is skipped.
    const writerSchema = {
      type: "record",
      name: "DropInts",
      fields: [{ name: "items", type: intArray }],
    };
    const readerSchema = { type: "record", name: "DropInts", fields: [] };
    await assertBothRefuse(
      fileBytes(writerSchema, [payload]),
      { readerSchema, maxItemsPerRecord: 3 },
      3,
    );
  });

  it("shares one count between kept and dropped fields", async () => {
    const field = (name: string) => ({ name, type: NULL_ARRAY });
    const writerSchema = {
      type: "record",
      name: "KeepOne",
      fields: [field("a"), field("b")],
    };
    const bytes = fileBytes(writerSchema, [
      [...nullArrayBytes(2), ...nullArrayBytes(2)],
    ]);
    // Keeping "a" reads then skips; keeping "b" skips then reads.
    for (const kept of ["a", "b"]) {
      const readerSchema = {
        type: "record",
        name: "KeepOne",
        fields: [field(kept)],
      };
      await assertBothRead(
        bytes,
        { readerSchema, maxItemsPerRecord: 4 },
        [{ [kept]: nulls(2) }],
      );
      await assertBothRefuse(
        bytes,
        { readerSchema, maxItemsPerRecord: 3 },
        3,
      );
    }
  });

  it("skips a size-prefixed map by its size whatever its count", async () => {
    const writerSchema = {
      type: "record",
      name: "DropHugeMap",
      fields: [
        { name: "entries", type: NULL_MAP },
        { name: "keep", type: "int" },
      ],
    };
    const readerSchema = {
      type: "record",
      name: "DropHugeMap",
      fields: [{ name: "keep", type: "int" }],
    };
    // As a number this count rounds down to 2 ** 53, still over the largest
    // limit. Skipping needs only the size, so the 3 bytes need not be entries.
    const count = 2n ** 53n + 1n;
    const block = [...varint(-count), ...varint(3), 0xff, 0xff, 0xff];
    // Then the 0 that ends the map, and 7 for `keep`.
    const payload = [...block, 0, ...varint(7)];
    const bytes = fileBytes(writerSchema, [payload]);
    await assertBothRead(bytes, { readerSchema }, [{ keep: 7 }]);
    await assertBothRefuse(
      bytes,
      { readerSchema, maxItemsPerRecord: Number.MAX_SAFE_INTEGER },
      Number.MAX_SAFE_INTEGER,
    );
  });

  it("refuses limits that are not positive safe integers", () => {
    for (const value of [0, -1, 1.5, NaN, Infinity, 2 ** 53]) {
      const message =
        `maxItemsPerRecord must be a positive safe integer, got ${value}`;
      const bytes = new Uint8Array();
      assertThrows(
        () => new AvroFileParser(bytes, { maxItemsPerRecord: value }),
        RangeError,
        message,
      );
      assertThrows(
        () => new SyncAvroFileParser(bytes, { maxItemsPerRecord: value }),
        RangeError,
        message,
      );
    }
  });

  it("applies the limit through AvroReader.fromBuffer and SyncAvroReader.fromBuffer", async () => {
    const message =
      "Record has more than maxItemsPerRecord (3) array items and map entries";
    const over = fileBytes(NULL_ARRAY, [nullArrayBytes(4)]);
    await assertRejects(
      async () => {
        const records: unknown[] = [];
        for await (
          const record of AvroReader.fromBuffer(over, {
            maxItemsPerRecord: 3,
          }).iterRecords()
        ) {
          records.push(record);
        }
        return records;
      },
      RangeError,
      message,
    );
    assertThrows(
      () =>
        Array.from(
          SyncAvroReader.fromBuffer(over, { maxItemsPerRecord: 3 })
            .iterRecords(),
        ),
      RangeError,
      message,
    );

    const within = fileBytes(NULL_ARRAY, [nullArrayBytes(3)]);
    const asyncRecords: unknown[] = [];
    for await (
      const record of AvroReader.fromBuffer(within, {
        maxItemsPerRecord: 3,
      }).iterRecords()
    ) {
      asyncRecords.push(record);
    }
    assertEquals(asyncRecords, [nulls(3)]);
    assertEquals(
      Array.from(
        SyncAvroReader.fromBuffer(within, { maxItemsPerRecord: 3 })
          .iterRecords(),
      ),
      [nulls(3)],
    );
  });
});
