import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../../avro_reader.ts";
import { SyncAvroReader } from "../../avro_reader_sync.ts";
import { LogicalType } from "../../schemas/logical/logical_type.ts";
import { NullType } from "../../schemas/primitive/null_type.ts";
import {
  AvroFileParser,
  type AvroFileParserOptions,
} from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import { ReadBufferError } from "../buffers/buffer_error.ts";
import { InvalidBlockError } from "../container/errors.ts";
import {
  avroString,
  headerBytes,
  SYNC,
  varint,
} from "../container/test/container_fixtures.ts";

type Options = Pick<
  AvroFileParserOptions,
  "maxItemsPerRecord" | "readerSchema"
>;

const MILLION = 1_000_000;
const EMPTY = { type: "record", name: "Empty", fields: [] };

/** A file with a block for each count, whose records take no bytes. */
function emptyRecords(schema: unknown, ...counts: number[]): Uint8Array {
  const header = headerBytes([["avro.schema", JSON.stringify(schema)]]);
  const blocks = counts.flatMap((count) => [...varint(count), 0, ...SYNC]);
  return Uint8Array.from([...header, ...blocks]);
}

/** How many records each parser reads. */
async function countBoth(file: Uint8Array, options?: Options) {
  let async = 0;
  for await (const _ of new AvroFileParser(file, options).iterRecords()) {
    async++;
  }
  let sync = 0;
  for (const _ of new SyncAvroFileParser(file, options).iterRecords()) {
    sync++;
  }
  return { async, sync };
}

/** Checks that both parsers read `before`, and then refuse the next block. */
async function assertBothRefuse(
  file: Uint8Array,
  before: unknown[] = [],
  options?: Options,
) {
  const records = new AvroFileParser(file, options).iterRecords();
  const syncRecords = new SyncAvroFileParser(file, options).iterRecords();
  for (const value of before) {
    assertEquals(await records.next(), { done: false, value });
    assertEquals(syncRecords.next(), { done: false, value });
  }
  const message = "records that take no bytes";
  const error = await assertRejects(
    () => records.next(),
    InvalidBlockError,
    message,
  );
  const syncError = assertThrows(
    () => syncRecords.next(),
    InvalidBlockError,
    message,
  );
  assertEquals(error.message, syncError.message);
}

describe("records that take no bytes", () => {
  it("reads 10 million of them", async () => {
    assertEquals(await countBoth(emptyRecords("null", 10 * MILLION)), {
      async: 10 * MILLION,
      sync: 10 * MILLION,
    });
  });

  it("refuses a trillion before reading any", async () => {
    await assertBothRefuse(emptyRecords("null", 1e12));
    await assertBothRefuse(emptyRecords(EMPTY, 1e12));
  });

  it("adds up the blocks of a file, and reads those before", async () => {
    const file = emptyRecords("null", 2, 10 * MILLION - 1);
    await assertBothRefuse(file, [null, null]);
  });

  it("adds up the blocks that several iterators of a parser read", async () => {
    const file = emptyRecords("null", 6 * MILLION, 6 * MILLION);
    const parser = new AvroFileParser(file);
    const syncParser = new SyncAvroFileParser(file);
    await parser.iterRecords().next();
    syncParser.iterRecords().next();
    // A new iterator starts at the next block.
    await assertRejects(() => parser.iterRecords().next(), InvalidBlockError);
    assertThrows(() => syncParser.iterRecords().next(), InvalidBlockError);
  });

  it("allows more with a higher maxItemsPerRecord", async () => {
    const count = 10 * MILLION + 1;
    const file = emptyRecords("null", count);
    assertEquals(await countBoth(file, { maxItemsPerRecord: count }), {
      async: count,
      sync: count,
    });
    await assertBothRefuse(file, [], { maxItemsPerRecord: 5 });
  });

  it("does not call a logical type before it refuses a block", async () => {
    let calls = 0;
    class Counted extends LogicalType<number, null> {
      constructor() {
        super(new NullType());
      }
      protected override isInstance(value: unknown): value is number {
        return typeof value === "number";
      }
      protected override toUnderlying(): null {
        return null;
      }
      protected override fromUnderlying(): number {
        return ++calls;
      }
      override toJSON() {
        return this.getUnderlyingType().toJSON();
      }
    }
    const readerSchema = new Counted();
    await assertBothRefuse(emptyRecords("null", 1e12), [], { readerSchema });
    assertEquals(calls, 0);
    // And it is called once for each record.
    assertEquals(await countBoth(emptyRecords("null", 2), { readerSchema }), {
      async: 2,
      sync: 2,
    });
    assertEquals(calls, 4);
  });

  it("is refused by the readers as well, each time", async () => {
    const file = emptyRecords("null", 1e12);
    const records = AvroReader.fromBuffer(file).iterRecords();
    const syncRecords = SyncAvroReader.fromBuffer(file).iterRecords();
    for (let attempt = 0; attempt < 2; attempt++) {
      await assertRejects(() => records.next(), InvalidBlockError);
      assertThrows(() => syncRecords.next(), InvalidBlockError);
    }
  });

  it("still reads a block that says it has more records than bytes", async () => {
    // It fails where the data ends, as before, as its records do take bytes.
    const header = headerBytes([["avro.schema", '"string"']]);
    const data = avroString("a");
    const file = Uint8Array.from([
      ...header,
      ...varint(1e12),
      ...varint(data.length),
      ...data,
      ...SYNC,
    ]);
    const records = new AvroFileParser(file).iterRecords();
    const syncRecords = new SyncAvroFileParser(file).iterRecords();
    assertEquals((await records.next()).value, "a");
    assertEquals(syncRecords.next().value, "a");
    await assertRejects(() => records.next(), ReadBufferError);
    assertThrows(() => syncRecords.next(), ReadBufferError);
  });
});
