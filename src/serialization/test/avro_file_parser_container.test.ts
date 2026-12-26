/**
 * Checks what AvroFileParser and SyncAvroFileParser do with the container
 * around the records: how much they read and hold, their size limits, and the
 * errors for files that are cut short or malformed.
 */
import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { Buffer } from "node:buffer";
import {
  AvroFileParser,
  type AvroFileParserOptions,
} from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import {
  InvalidBlockError,
  InvalidHeaderError,
  SyncMismatchError,
  TruncatedFileError,
  UnsupportedCodecError,
} from "../container/errors.ts";
import {
  headerBytes,
  SYNC,
  varint,
  writeContainer,
} from "../container/test/container_fixtures.ts";
import { chunksFromBytes } from "../internal/chunk_sources.ts";
import { syncChunksFromBytes } from "../internal/chunk_sources_sync.ts";
import { ChunkSource } from "../streams/chunk_source.ts";
import { SyncChunkSource } from "../streams/chunk_source_sync.ts";
import { reusingSource, syncReusingSource } from "../internal/test/fixtures.ts";

/** Metadata naming a codec that a test supplies the decoder for. */
const CUSTOM_CODEC: [string, string][] = [["avro.codec", "custom"]];

type Limits = Pick<AvroFileParserOptions, "maxHeaderBytes" | "maxBlockBytes">;

async function collect(parser: AvroFileParser): Promise<unknown[]> {
  const records: unknown[] = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  return records;
}

/** Reads `bytes` with both parsers, checking they agree. */
async function readBoth(
  bytes: Uint8Array,
  chunkSize?: number,
  limits?: Limits,
): Promise<unknown[]> {
  const records = await collect(
    new AvroFileParser(chunksFromBytes(bytes, chunkSize), limits),
  );
  const sync = new SyncAvroFileParser(
    syncChunksFromBytes(bytes, chunkSize),
    limits,
  );
  assertEquals(Array.from(sync.iterRecords()), records);
  return records;
}

/** Checks that both parsers throw `ErrorClass`, and returns the async error. */
async function assertBothThrow<E extends Error>(
  bytes: Uint8Array,
  // deno-lint-ignore no-explicit-any
  ErrorClass: new (...args: any[]) => E,
  message: string,
  limits?: Limits,
): Promise<E> {
  const error = await assertRejects(
    () => collect(new AvroFileParser(bytes, limits)),
    ErrorClass,
    message,
  );
  assertThrows(
    () => Array.from(new SyncAvroFileParser(bytes, limits).iterRecords()),
    ErrorClass,
    message,
  );
  return error;
}

/** A file with schema `"boolean"`, extra metadata, and the given blocks. */
function booleanFile(
  blocks: number[][],
  metadata: [string, string][] = [],
): Uint8Array {
  const header = headerBytes([["avro.schema", '"boolean"'], ...metadata]);
  return Uint8Array.from([...header, ...blocks.flat()]);
}

/** A block of booleans, encoded one byte each. */
function booleanBlock(values: boolean[]): number[] {
  return [
    ...varint(values.length),
    ...varint(values.length),
    ...values.map(Number),
    ...SYNC,
  ];
}

/** A chunk source fed by hand, like a stream whose producer pauses. */
class ManualSource extends ChunkSource {
  #ready: (Uint8Array | undefined | Error)[] = [];
  #waiting: (() => void) | undefined;

  push(item: Uint8Array | undefined | Error): void {
    this.#ready.push(item);
    this.#waiting?.();
  }

  async readNext(): Promise<Uint8Array | undefined> {
    while (this.#ready.length === 0) {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => {
          this.#waiting = undefined;
          reject(new Error("unexpected read: no chunk arrived"));
        }, 2000);
        this.#waiting = () => {
          clearTimeout(timer);
          this.#waiting = undefined;
          resolve();
        };
      });
    }
    const item = this.#ready.shift();
    if (item instanceof Error) {
      throw item;
    }
    return item;
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

describe("file parsers and the container", () => {
  it("read the same records whatever the chunk size", async () => {
    const bytes = writeContainer(200, { blockSize: 256 });
    const expected = await readBoth(bytes);
    assertEquals(expected.length, 200);
    for (const chunkSize of [1, 2, 15, 16, 17, 255, 4096]) {
      assertEquals(await readBoth(bytes, chunkSize), expected);
    }
  });

  it("accept an ArrayBuffer, or a view into a larger one", async () => {
    const bytes = booleanFile([booleanBlock([true, false])]);
    const padded = new Uint8Array(bytes.length + 20);
    padded.set(bytes, 7);
    const view = padded.subarray(7, 7 + bytes.length);
    assertEquals(await readBoth(view), [true, false]);
    assertEquals(
      await collect(new AvroFileParser(bytes.slice().buffer)),
      [true, false],
    );
    assertEquals(
      Array.from(new SyncAvroFileParser(bytes.slice().buffer).iterRecords()),
      [true, false],
    );
    assertEquals(await collect(new AvroFileParser(view)), [true, false]);
  });

  it("yield each block as soon as it arrives", async () => {
    // The smallest blocks there are: a reader that waited for a full-length
    // block head would hold each one back until the next arrived.
    const source = new ManualSource();
    const records = new AvroFileParser(source).iterRecords();
    source.push(booleanFile([]));
    for (const value of [true, false, true]) {
      source.push(Uint8Array.from(booleanBlock([value])));
      assertEquals(await records.next(), { done: false, value });
    }
    source.push(undefined);
    assertEquals(await records.next(), { done: true, value: undefined });
  });

  it("share one header read between concurrent calls", async () => {
    const source = new ManualSource();
    const parser = new AvroFileParser(source);
    const first = parser.iterRecords().next();
    const headers = Promise.all([parser.getHeader(), parser.getHeader()]);
    const bytes = booleanFile([booleanBlock([true])]);
    source.push(bytes.subarray(0, 10));
    source.push(bytes.subarray(10));

    assertEquals(await first, { done: false, value: true });
    for (const header of await headers) {
      assertEquals(header.sync, SYNC);
      assertEquals(header.magic, Uint8Array.of(0x4f, 0x62, 0x6a, 0x01));
    }
  });

  it("continue after a read that failed inside the header", async () => {
    const source = new ManualSource();
    const parser = new AvroFileParser(source);
    const bytes = booleanFile([booleanBlock([true])]);
    source.push(bytes.subarray(0, 10));
    source.push(new Error("connection reset"));
    await assertRejects(() => parser.getHeader(), Error, "connection reset");

    source.push(bytes.subarray(10));
    source.push(undefined);
    assertEquals((await parser.getHeader()).sync, SYNC);
    assertEquals(await collect(parser), [true]);
  });

  it("say where a file that is cut short ends", async () => {
    const block = booleanBlock([true, false]);
    const whole = booleanFile([booleanBlock([true]), block]);
    const blockOffset = whole.length - block.length;
    const headerLength = booleanFile([]).length;

    for (let end = 0; end < whole.length; end++) {
      if (end === headerLength || end === blockOffset) {
        // Ends between blocks: a complete, shorter file.
        assertEquals(
          await readBoth(whole.subarray(0, end)),
          end === headerLength ? [] : [true],
        );
        continue;
      }
      const section = end < headerLength
        ? "the header"
        : `the block at offset ${
          end < blockOffset ? headerLength : blockOffset
        }`;
      const error = await assertBothThrow(
        whole.subarray(0, end),
        TruncatedFileError,
        `data ends at offset ${end}, inside ${section}`,
      );
      assertEquals(error.offset, end);
    }
  });

  it("refuse blocks over maxBlockBytes before reading them", async () => {
    const small = booleanBlock([true]);
    const bytes = booleanFile([small, booleanBlock(Array(9).fill(true))]);
    const limits = { maxBlockBytes: 8 };
    await assertBothThrow(
      bytes,
      InvalidBlockError,
      "9 bytes of data, more than maxBlockBytes (8)",
      limits,
    );
    assertEquals((await readBoth(bytes, 5, { maxBlockBytes: 9 })).length, 10);

    // A huge length alone is refused by default, without waiting for the data.
    const source = new ManualSource();
    source.push(booleanFile([[...varint(1), ...varint(2 ** 40)]]));
    await assertRejects(
      () => collect(new AvroFileParser(source)),
      InvalidBlockError,
      "more than maxBlockBytes (67108864)",
    );
  });

  it("refuse headers over maxHeaderBytes", async () => {
    const bytes = booleanFile([], [["note", "x".repeat(500)]]);
    await assertBothThrow(
      bytes,
      InvalidHeaderError,
      "more than maxHeaderBytes (100)",
      { maxHeaderBytes: 100 },
    );
    assertEquals(await readBoth(bytes, 50), []);
  });

  it("refuse limits that are not positive integers", () => {
    for (const value of [0, -1, 1.5, NaN, Infinity]) {
      for (const name of ["maxHeaderBytes", "maxBlockBytes"]) {
        const message = `${name} must be a positive safe integer, got ${value}`;
        const limits = { [name]: value };
        const bytes = new Uint8Array();
        assertThrows(
          () => new AvroFileParser(bytes, limits),
          RangeError,
          message,
        );
        assertThrows(
          () => new SyncAvroFileParser(bytes, limits),
          RangeError,
          message,
        );
      }
    }
  });

  it("accept a source again after refusing its options", async () => {
    const bytes = booleanFile([booleanBlock([true, false])]);
    const source = chunksFromBytes(bytes);
    const syncSource = syncChunksFromBytes(bytes);
    const limits = { maxBlockBytes: 0 };
    assertThrows(() => new AvroFileParser(source, limits), RangeError);
    assertThrows(() => new SyncAvroFileParser(syncSource, limits), RangeError);
    // Decoders are checked after the limits. "null" is built in.
    assertThrows(
      () =>
        new AvroFileParser(source, {
          decoders: { "null": { decode: (data) => Promise.resolve(data) } },
        }),
      Error,
      "Cannot override built-in decoder",
    );
    assertThrows(
      () =>
        new SyncAvroFileParser(syncSource, {
          decoders: { "null": { decode: (data) => data } },
        }),
      Error,
      "Cannot override built-in decoder",
    );

    assertEquals(await collect(new AvroFileParser(source)), [true, false]);
    assertEquals(
      Array.from(new SyncAvroFileParser(syncSource).iterRecords()),
      [true, false],
    );
  });

  it("free their source for another parser when released", async () => {
    const bytes = booleanFile([booleanBlock([true]), booleanBlock([false])]);
    const source = chunksFromBytes(bytes);
    const syncSource = syncChunksFromBytes(bytes);
    const parser = new AvroFileParser(source);
    const syncParser = new SyncAvroFileParser(syncSource);
    assertThrows(() => new AvroFileParser(source), Error, "locked");
    assertThrows(() => new SyncAvroFileParser(syncSource), Error, "locked");

    parser.releaseLock();
    syncParser.releaseLock();

    new AvroFileParser(source);
    new SyncAvroFileParser(syncSource);
    await assertRejects(() => collect(parser), Error, "was closed");
    assertThrows(
      () => Array.from(syncParser.iterRecords()),
      Error,
      "was closed",
    );
  });

  for (const outcome of ["succeeds", "rejects"]) {
    it(`free the source while a released decoder ${outcome}`, async () => {
      const bytes = booleanFile([booleanBlock([false])], CUSTOM_CODEC);
      // One chunk, so that the block is a view of the source's buffer.
      const source = reusingSource(bytes, bytes.length);
      const decoding = Promise.withResolvers<void>();
      const gate = Promise.withResolvers<void>();
      let input!: Uint8Array;
      const parser = new AvroFileParser(source, {
        decoders: {
          custom: {
            async decode(data) {
              input = data;
              decoding.resolve();
              await gate.promise;
              if (outcome === "rejects") {
                throw new Error("bad data");
              }
              return data;
            },
          },
        },
      });
      const pending = assertRejects(
        () => parser.iterRecords().next(),
        Error,
        "was closed",
      );
      await decoding.promise;

      parser.releaseLock();
      parser.releaseLock();

      new AvroFileParser(source);
      // Overwrites the source's buffer, but not what the decoder was given: the
      // block's one record, `false`.
      await source.readNext();
      assertEquals(input, Uint8Array.of(0));
      gate.resolve();
      await pending;
      // The released parser must not unlock the next one.
      parser.releaseLock();
      assertThrows(() => new AvroFileParser(source), Error, "locked");
    });
  }

  it("free the source when a decoder releases it and then throws", async () => {
    const bytes = booleanFile([booleanBlock([false])], CUSTOM_CODEC);
    const source = chunksFromBytes(bytes);
    const parser: AvroFileParser = new AvroFileParser(source, {
      decoders: {
        custom: {
          decode() {
            parser.releaseLock();
            throw new Error("bad data");
          },
        },
      },
    });

    await assertRejects(() => collect(parser), Error, "was closed");

    new AvroFileParser(source);
  });

  it("fail with the closed error wherever a read is released", async () => {
    const bytes = booleanFile([booleanBlock([false])]);
    const closed = "This reader was closed and cannot read any more";
    // Releases after 0, 1, 2, ... microtasks, to hit every point in the read,
    // with the header still to be read and already read, and with a file that
    // is whole and one that is cut short.
    const cases = [
      { end: bytes.length, chunkSize: bytes.length, expected: false },
      { end: bytes.length, chunkSize: 7, expected: false },
      {
        end: bytes.length - 1,
        chunkSize: 7,
        expected: `data ends at offset ${bytes.length - 1}`,
      },
    ];
    for (const { end, chunkSize, expected } of cases) {
      for (const readHeader of [true, false]) {
        for (let ticks = 0; ticks < 60; ticks++) {
          const source = reusingSource(bytes.subarray(0, end), chunkSize);
          const parser = new AvroFileParser(source);
          if (readHeader) {
            await parser.getHeader();
          }
          const next = parser.iterRecords().next();
          const released = (async () => {
            for (let i = 0; i < ticks; i++) {
              await null;
            }
            parser.releaseLock();
            try {
              new AvroFileParser(source).releaseLock();
            } catch {
              return; // Still locked, so nothing can overwrite the chunk.
            }
            // Overwrites the buffer, as the next parser's first read would.
            await source.readNext();
          })();
          const result = await next.then(
            ({ value }) => value,
            (error: Error) => error.message,
          );
          await released;
          assert(
            result === closed || result === expected ||
              String(result).includes(`${expected}, inside`),
            `after ${ticks} ticks: ${result}`,
          );
        }
      }
    }
  });

  // Each file has one block: its record count, its size in bytes, the booleans,
  // and the sync marker. The second has a byte left over after its only record,
  // which a released parser never reports.
  for (const block of [[true, false], [true]]) {
    const extra = block.length === 1 ? [0] : [];
    const data = [...block.map(Number), ...extra];
    const bytes = booleanFile([[
      ...varint(block.length),
      ...varint(data.length),
      ...data,
      ...SYNC,
    ]]);

    it(`stop at the next record of ${block.length} once released`, async () => {
      const parser = new AvroFileParser(bytes);
      const records = parser.iterRecords();
      assertEquals(await records.next(), { done: false, value: true });
      parser.releaseLock();
      await assertRejects(() => records.next(), Error, "was closed");

      const syncParser = new SyncAvroFileParser(bytes);
      const syncRecords = syncParser.iterRecords();
      assertEquals(syncRecords.next(), { done: false, value: true });
      syncParser.releaseLock();
      assertThrows(() => syncRecords.next(), Error, "was closed");
    });
  }

  for (const outcome of ["returns", "throws"]) {
    it(`free the source while a released sync decoder ${outcome}`, () => {
      const bytes = booleanFile([booleanBlock([false])], CUSTOM_CODEC);
      // One chunk, so that the block is a view of the source's buffer.
      const source = syncReusingSource(bytes, bytes.length);
      let input!: Uint8Array;
      const parser: SyncAvroFileParser = new SyncAvroFileParser(source, {
        decoders: {
          custom: {
            decode(data) {
              input = data;
              parser.releaseLock();
              parser.releaseLock();
              new SyncAvroFileParser(source);
              // Overwrites the source's buffer.
              source.readNext();
              if (outcome === "throws") {
                throw new Error("bad data");
              }
              return data;
            },
          },
        },
      });

      assertThrows(
        () => parser.iterRecords().next(),
        Error,
        "was closed",
      );
      // The decoder's input was not overwritten: the block's one record, `false`.
      assertEquals(input, Uint8Array.of(0));
      // The released parser must not unlock the next one.
      parser.releaseLock();
      assertThrows(() => new SyncAvroFileParser(source), Error, "locked");
    });
  }

  it("report being released rather than a reader schema problem", async () => {
    const bytes = booleanFile([booleanBlock([false])]);
    // A boolean cannot be read as a string.
    const options = { readerSchema: "string" };
    const parser = new AvroFileParser(bytes, options);
    const syncParser = new SyncAvroFileParser(bytes, options);
    // Reads the header, which is then cached.
    await parser.getHeader();
    syncParser.getHeader();

    parser.releaseLock();
    syncParser.releaseLock();

    await assertRejects(() => collect(parser), Error, "was closed");
    assertThrows(
      () => Array.from(syncParser.iterRecords()),
      Error,
      "was closed",
    );
  });

  it("throw SyncMismatchError with the offset of the bad block", async () => {
    const block = booleanBlock([true]);
    block[block.length - 1] ^= 0xff;
    const bytes = booleanFile([booleanBlock([true]), block]);
    const error = await assertBothThrow(
      bytes,
      SyncMismatchError,
      "sync marker mismatch",
    );
    assertEquals(error.blockOffset, bytes.length - block.length);
  });

  it("throw InvalidBlockError for a record count above MAX_SAFE_INTEGER", async () => {
    const count = BigInt(Number.MAX_SAFE_INTEGER) + 1n;
    await assertBothThrow(
      booleanFile([[...varint(count), ...varint(0), ...SYNC]]),
      InvalidBlockError,
      "block at offset",
    );
  });

  it("keep the SyntaxError of a bad schema as the cause", async () => {
    const error = await assertBothThrow(
      headerBytes([["avro.schema", "{not json"]]),
      InvalidHeaderError,
      "avro.schema is not valid JSON",
    );
    assertInstanceOf(error.cause, SyntaxError);
  });

  it("turn a schema that is valid JSON into an invalid header", async () => {
    const bytes = headerBytes([["avro.schema", "null"]]);
    const error = await assertBothThrow(
      bytes,
      InvalidHeaderError,
      "invalid avro.schema: Unsupported Avro schema: null",
    );
    assertInstanceOf(error.cause, Error);
    const parser = new AvroFileParser(bytes);
    await assertRejects(
      () => parser.getHeader(),
      InvalidHeaderError,
      "invalid avro.schema",
    );
    await assertRejects(
      () => parser.getHeader(),
      InvalidHeaderError,
      "invalid avro.schema",
    );
  });

  it("only use a codec's own decoder, even one named like a method", async () => {
    const bytes = booleanFile([booleanBlock([true])], [
      ["avro.codec", "toString"],
    ]);
    await assertBothThrow(
      bytes,
      UnsupportedCodecError,
      "Unsupported codec: toString",
    );
    const asyncParser = new AvroFileParser(bytes, {
      decoders: { toString: { decode: (d: Uint8Array) => Promise.resolve(d) } },
    });
    const syncParser = new SyncAvroFileParser(bytes, {
      decoders: { toString: { decode: (d: Uint8Array) => d } },
    });
    assertEquals(await collect(asyncParser), [true]);
    assertEquals(Array.from(syncParser.iterRecords()), [true]);
  });

  it("do not let decoded values share memory with the input", async () => {
    const header = headerBytes([["avro.schema", '"bytes"']]);
    const bytes = Uint8Array.from([
      ...header,
      ...varint(1),
      ...varint(3),
      ...varint(2),
      7,
      8,
      ...SYNC,
    ]);
    const [value] = await readBoth(bytes) as Uint8Array[];
    const sync = new SyncAvroFileParser(bytes);
    const [syncValue] = Array.from(sync.iterRecords()) as Uint8Array[];
    bytes.fill(0);
    assertEquals(value, Uint8Array.of(7, 8));
    assertEquals(syncValue, Uint8Array.of(7, 8));
  });

  it("read correctly from a source that reuses one buffer", async () => {
    const bytes = writeContainer(200, { blockSize: 256 });
    const expected = await readBoth(bytes);
    for (const chunkSize of [1, 20, 100, 300, 2000]) {
      const sync = new SyncAvroFileParser(syncReusingSource(bytes, chunkSize));
      assertEquals(Array.from(sync.iterRecords()), expected);
      const parser = new AvroFileParser(reusingSource(bytes, chunkSize));
      assertEquals(await collect(parser), expected);
    }
  });

  it("skip a block with a bad sync marker when iterated again", async () => {
    const bad = booleanBlock([false]);
    bad[bad.length - 1] ^= 0xff;
    const bytes = booleanFile([
      booleanBlock([true]),
      bad,
      booleanBlock([true]),
    ]);
    const parser = new AvroFileParser(bytes);
    await assertRejects(() => collect(parser), SyncMismatchError);
    assertEquals(await collect(parser), [true]);

    const sync = new SyncAvroFileParser(bytes);
    assertThrows(() => Array.from(sync.iterRecords()), SyncMismatchError);
    assertEquals(Array.from(sync.iterRecords()), [true]);
  });

  it("keep resolving to the reader schema when iterated again", async () => {
    const intBlock = (value: number) => [
      ...varint(1),
      ...varint(1),
      ...varint(value),
      ...SYNC,
    ];
    const bad = intBlock(1);
    bad[bad.length - 1] ^= 0xff;
    const bytes = Uint8Array.from([
      ...headerBytes([["avro.schema", '"int"']]),
      ...bad,
      ...intBlock(2),
    ]);
    const options = { readerSchema: "long" };
    const parser = new AvroFileParser(bytes, options);
    await assertRejects(() => collect(parser), SyncMismatchError);
    assertEquals(await collect(parser), [2n]);

    const sync = new SyncAvroFileParser(bytes, options);
    assertThrows(() => Array.from(sync.iterRecords()), SyncMismatchError);
    assertEquals(Array.from(sync.iterRecords()), [2n]);
  });

  it("refuse a block with data after its last record", async () => {
    const block = [...varint(1), ...varint(3), 1, 1, 0, ...SYNC];
    await assertBothThrow(
      booleanFile([block]),
      InvalidBlockError,
      "data left over after its 1 records",
    );
    await assertBothThrow(
      booleanFile([[0, ...varint(1), 1, ...SYNC]]),
      InvalidBlockError,
      "data left over after its 0 records",
    );
  });

  it("read each header entry once, however small the chunks", async () => {
    // Reading the entries again for every chunk would decode millions of keys.
    const entries = Array.from(
      { length: 2000 },
      (_, i): [string, string] => [`k${i}`, ""],
    );
    const bytes = booleanFile([booleanBlock([true])], entries);
    const original = TextDecoder.prototype.decode;
    let calls = 0;
    TextDecoder.prototype.decode = function (...args) {
      calls++;
      return original.apply(this, args);
    };
    try {
      assertEquals(await readBoth(bytes, 16), [true]);
    } finally {
      TextDecoder.prototype.decode = original;
    }
    // Two parsers; each decodes every key, the schema, and little else.
    assertEquals(calls < 2 * 2010, true, `${calls} calls`);
  });

  it("refuse input that is not bytes", () => {
    // deno-lint-ignore no-explicit-any
    const blob = new Blob([]) as any;
    const message = "Expected an ArrayBuffer or Uint8Array, got [object Blob]";
    assertThrows(() => new AvroFileParser(blob), TypeError, message);
    assertThrows(() => new SyncAvroFileParser(blob), TypeError, message);
  });

  it("read correctly when a decoder reuses its output", async () => {
    // A file with one block of two ints, `value` and `value + 1`. Its codec is
    // "x", so that the parsers use the decoder below.
    const file = (value: number) =>
      Uint8Array.from([
        ...headerBytes([["avro.schema", '"int"'], ["avro.codec", "x"]]),

        // A block starts with its record count and its size in bytes. These
        // ints are small enough to take one byte each, so both are 2.
        ...varint(2),
        ...varint(2),

        // The two records, then the sync marker that ends the block.
        ...varint(value),
        ...varint(value + 1),
        ...SYNC,
      ]);
    // Returned by every call, so each block overwrites the one before it.
    const output = new Uint8Array(2);
    const decode = (data: Uint8Array) => {
      output.set(data);
      return output;
    };

    // Two readers taking turns, sharing one decoder.
    const sync = [1, 11].map((value) =>
      new SyncAvroFileParser(file(value), { decoders: { x: { decode } } })
        .iterRecords()
    );
    assertEquals(
      [...sync, ...sync].map((records) => records.next().value),
      [1, 11, 2, 12],
    );
    const x = { decode: (data: Uint8Array) => Promise.resolve(decode(data)) };
    const parsers = [1, 11].map((value) =>
      new AvroFileParser(file(value), { decoders: { x } }).iterRecords()
    );
    const values: unknown[] = [];
    for (const records of [...parsers, ...parsers]) {
      values.push((await records.next()).value);
    }
    assertEquals(values, [1, 11, 2, 12]);
  });

  it("read correctly when overlapping decodes share one output", async () => {
    // A file with one block of one boolean, encoded in one byte.
    const file = (value: boolean) =>
      booleanFile([booleanBlock([value])], CUSTOM_CODEC);
    // Returned by every call, so each decode overwrites the one before it.
    const output = new Uint8Array(1);
    const gates = [0, 1].map(() => Promise.withResolvers<void>());
    let calls = 0;
    const custom = {
      async decode(data: Uint8Array) {
        await gates[calls++].promise;
        output.set(data);
        return output;
      },
    };
    const reads = [false, true].map((value) =>
      collect(new AvroFileParser(file(value), { decoders: { custom } }))
    );
    // Waits for both decodes to start.
    while (calls < 2) {
      await new Promise((resolve) => setTimeout(resolve));
    }

    // The second decode finishes right behind the first, two microtasks later.
    gates[0].resolve();
    await null;
    await null;
    gates[1].resolve();

    assertEquals(await Promise.all(reads), [[false], [true]]);
  });

  it("copy header values, even from a Node Buffer", async () => {
    const bytes = Buffer.from(booleanFile([], [["note", "hi"]]));
    const headers = [
      await new AvroFileParser(bytes).getHeader(),
      new SyncAvroFileParser(bytes).getHeader(),
    ];
    bytes.fill(0);
    for (const { meta, sync } of headers) {
      assertEquals(meta.get("note"), Uint8Array.of(0x68, 0x69));
      assertEquals(sync, SYNC);
    }
  });

  it("ask for a chunk only when the ones before it are used up", async () => {
    const blocks = 20;
    let served = 0;
    let read = 0;
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        // Chunk 0 is the header; chunk n + 1 is block n, of two records.
        assertEquals(read, Math.max(0, served - 1) * 2);
        const chunk = served === 0
          ? booleanFile([])
          : Uint8Array.from(booleanBlock([true, false]));
        return Promise.resolve(served++ <= blocks ? chunk : undefined);
      }

      close() {
        return Promise.resolve();
      }
    }();
    for await (const _ of new AvroFileParser(source).iterRecords()) {
      read++;
    }
    assertEquals(read, blocks * 2);
  });
});

describe("a source that fails once", () => {
  const bytes = writeContainer(12, { blockSize: 64 });
  const ids = Array.from({ length: 12 }, (_, i) => BigInt(i));

  /** Returns a function that throws on call number `failAt`, counted from 0. */
  function failOnce(failAt: number) {
    let calls = 0;
    return () => {
      if (calls++ === failAt) {
        throw new Error("connection reset");
      }
    };
  }

  for (const chunkSize of [1, 7, 100]) {
    // One more than the reads needed, so that the last run does not fail.
    const reads = Math.ceil(bytes.length / chunkSize) + 2;

    it(`loses and repeats no records in chunks of ${chunkSize}`, async () => {
      for (let failAt = 0; failAt < reads; failAt++) {
        const chunks = chunksFromBytes(bytes, chunkSize);
        const check = failOnce(failAt);
        const parser = new AvroFileParser(
          new class extends ChunkSource {
            // deno-lint-ignore require-await
            async readNext() {
              check();
              return chunks.readNext();
            }

            close() {
              return chunks.close();
            }
          }(),
        );
        const read: unknown[] = [];
        const readOn = async () => {
          for await (const record of parser.iterRecords()) {
            read.push((record as { id: bigint }).id);
          }
        };
        if (failAt < reads - 1) {
          await assertRejects(readOn, Error, "connection reset");
        }
        await readOn();
        assertEquals(read, ids, `failAt ${failAt}`);
      }
    });

    it(`loses and repeats no records in chunks of ${chunkSize} (sync)`, () => {
      for (let failAt = 0; failAt < reads; failAt++) {
        const chunks = syncChunksFromBytes(bytes, chunkSize);
        const check = failOnce(failAt);
        const parser = new SyncAvroFileParser(
          new class extends SyncChunkSource {
            readNext() {
              check();
              return chunks.readNext();
            }

            close() {
              return chunks.close();
            }
          }(),
        );
        const read: unknown[] = [];
        const readOn = () => {
          for (const record of parser.iterRecords()) {
            read.push((record as { id: bigint }).id);
          }
        };
        if (failAt < reads - 1) {
          assertThrows(readOn, Error, "connection reset");
        }
        readOn();
        assertEquals(read, ids, `failAt ${failAt}`);
      }
    });
  }
});

it("a decoder that detaches its input does not affect the rest of the file", async () => {
  const header = headerBytes([
    ["avro.schema", '"boolean"'],
    ["avro.codec", "custom"],
  ]);
  const block = [...varint(1), ...varint(1), 1, ...SYNC];
  const bytes = Uint8Array.from([...header, ...block, ...block]);
  // The first chunk ends exactly where the first block does.
  const chunkSize = header.length + block.length;
  // Each decoder has its own copy of the block, so the chunk stays readable.
  const decode = (data: Uint8Array) => {
    const copy = data.slice();
    structuredClone(data.buffer, { transfer: [data.buffer as ArrayBuffer] });
    return copy;
  };

  const parser = new AvroFileParser(chunksFromBytes(bytes.slice(), chunkSize), {
    // deno-lint-ignore require-await
    decoders: { custom: { decode: async (data) => decode(data) } },
  });
  assertEquals(await collect(parser), [true, true]);
  const sync = new SyncAvroFileParser(
    syncChunksFromBytes(bytes.slice(), chunkSize),
    { decoders: { custom: { decode } } },
  );
  assertEquals(Array.from(sync.iterRecords()), [true, true]);
});

it("refuses a decoder result that is not a Uint8Array", async () => {
  const bytes = Uint8Array.from([
    ...headerBytes([["avro.schema", '"int"'], ["avro.codec", "custom"]]),

    // One block: its record count, its size in bytes, 3 bytes of data, and the
    // sync marker. The decoder ignores the data, so its values do not matter.
    ...varint(3),
    ...varint(3),
    ...[1, 2, 3],
    ...SYNC,
  ]);
  // Passed to `new Uint8Array`, both would make 3 zeros: 3 valid int records.
  for (const result of [3, new ArrayBuffer(3)]) {
    const output = result as unknown as Uint8Array;
    const message = "The decoder must return a Uint8Array";
    const parser = new AvroFileParser(bytes, {
      decoders: { custom: { decode: () => Promise.resolve(output) } },
    });
    await assertRejects(() => collect(parser), TypeError, message);
    const sync = new SyncAvroFileParser(bytes, {
      decoders: { custom: { decode: () => output } },
    });
    assertThrows(() => Array.from(sync.iterRecords()), TypeError, message);
  }
});

it("refuses a negative length in a dropped field", async () => {
  // The reader schema below keeps only `x`, so the map `a` is skipped.
  const fields = [
    { name: "a", type: { type: "map", values: "string" } },
    { name: "x", type: "int" },
  ];
  const schema = JSON.stringify({ type: "record", name: "R", fields });
  // One record. The corrupt length comes after 3 bytes, so skipping -3 bytes
  // would go back to the start of the map, and read it again forever.
  const data = [
    // The map `a`: a count of 1, then an entry whose key is the empty string
    // (length 0), and whose value has a length of -3.
    ...varint(1),
    ...varint(0),
    ...varint(-3),
    // The count of 0 that ends the map.
    0,
    // The int `x`.
    ...varint(7),
  ];
  const bytes = Uint8Array.from([
    ...headerBytes([["avro.schema", schema]]),

    // One block: its record count, its size in bytes, the record, and the sync
    // marker.
    ...varint(1),
    ...varint(data.length),
    ...data,
    ...SYNC,
  ]);
  const readerSchema = { type: "record", name: "R", fields: [fields[1]] };
  const parser = new AvroFileParser(bytes, { readerSchema });
  await assertRejects(() => collect(parser), RangeError, "negative");
  const sync = new SyncAvroFileParser(bytes, { readerSchema });
  assertThrows(() => Array.from(sync.iterRecords()), RangeError, "negative");
});
