import { assert, assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { spy } from "@std/testing/mock";
import { DirectSyncWritableTap } from "../direct_writable_tap_sync.ts";
import type { IWritableBuffer } from "../buffers/buffer.ts";
import { AvroFileParser } from "../avro_file_parser.ts";
import type { BlockInfo } from "../block_info.ts";
import { AvroFileWriter, type AvroWriterOptions } from "../avro_file_writer.ts";
import {
  decode as decodeString,
  encode as encodeString,
} from "../../serialization/text_encoding.ts";

const SIMPLE_SCHEMA = {
  type: "record",
  name: "test.Simple",
  fields: [
    { name: "id", type: "int" },
    { name: "name", type: "string" },
  ],
} as const;

const SAMPLE_RECORDS = [
  { id: 1, name: "alpha" },
  { id: 2, name: "beta" },
  { id: 3, name: "gamma" },
];

class CollectingWritableBuffer implements IWritableBuffer {
  #chunks: Uint8Array[] = [];

  // deno-lint-ignore require-await
  async appendBytes(data: Uint8Array): Promise<void> {
    if (data.length === 0) {
      return;
    }
    this.#chunks.push(data.slice());
  }

  // deno-lint-ignore require-await
  async isValid(): Promise<boolean> {
    return true;
  }

  // deno-lint-ignore require-await
  async canAppendMore(_size: number): Promise<boolean> {
    return true;
  }

  toArrayBuffer(): ArrayBuffer {
    const total = this.#chunks.reduce((sum, chunk) => sum + chunk.length, 0);
    const combined = new Uint8Array(total);
    let offset = 0;
    for (const chunk of this.#chunks) {
      combined.set(chunk, offset);
      offset += chunk.length;
    }
    return combined.buffer.slice(
      combined.byteOffset,
      combined.byteOffset + combined.byteLength,
    );
  }
}

function createParser(
  buffer: CollectingWritableBuffer,
): AvroFileParser {
  return new AvroFileParser(buffer.toArrayBuffer());
}

async function collectRecords(parser: AvroFileParser): Promise<unknown[]> {
  const records: unknown[] = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  return records;
}

describe("AvroFileWriter", () => {
  describe("Constructor validation tests", () => {
    it("requires a schema", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(
            buffer,
            undefined as unknown as AvroWriterOptions,
          ),
        Error,
        "requires a schema",
      );
    });

    it("rejects negative block size", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            blockSize: -1,
          }),
        RangeError,
        "blockSize must be a positive integer byte count.",
      );
    });

    it("rejects fractional block size", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            blockSize: 1.5,
          }),
        RangeError,
        "blockSize must be a positive integer byte count.",
      );
    });

    it("rejects zero block size", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            blockSize: 0,
          }),
        RangeError,
        "blockSize must be a positive integer byte count.",
      );
    });

    it("rejects infinite block size", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            blockSize: Infinity,
          }),
        RangeError,
        "blockSize must be a positive integer byte count.",
      );
    });

    it("throws when sync marker size is invalid", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            syncMarker: new Uint8Array(4),
          }),
        Error,
        "Sync marker must be",
      );
    });

    it("rejects overriding built-in encoders", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            // deno-lint-ignore require-await
            encoders: { "null": { encode: async () => new Uint8Array() } },
          }),
        Error,
        "Cannot override built-in encoder",
      );
    });

    it("throws when codec is not supported", async () => {
      const buffer = new CollectingWritableBuffer();
      await assertRejects(
        async () => {
          const writer = new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            codec: "nonexistent",
            encoders: {
              "custom": {
                // deno-lint-ignore require-await
                encode: async (data: Uint8Array) => data,
              },
            },
          });
          await writer.close(); // Close to trigger header write
        },
        Error,
        "Unsupported codec: nonexistent. Provide a custom encoder.",
      );
    });
  });

  describe("Metadata handling tests", () => {
    it("supports additional metadata entries", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        metadata: { "app.name": "writer-test" },
      });
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      const appName = header.meta.get("app.name");
      assert(appName, "app.name metadata should be present");
      assertEquals(decodeString(appName), "writer-test");
    });

    it("keeps the sign of a default of -0 in the schema", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: {
          type: "record",
          name: "R",
          fields: [{ name: "f", type: "double", default: -0 }],
        },
      });
      await writer.close();

      const header = await createParser(buffer).getHeader();
      const schema = decodeString(header.meta.get("avro.schema")!);
      assert(schema.includes('"default":-0.0'), schema);
    });

    it("writes the holes of an array default as null", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: {
          type: "record",
          name: "R",
          fields: [{
            name: "f",
            type: { type: "array", items: "null" },
            default: new Array(2),
          }],
        },
      });
      await writer.close();

      const header = await createParser(buffer).getHeader();
      const schema = decodeString(header.meta.get("avro.schema")!);
      assertEquals(JSON.parse(schema).fields[0].default, [null, null]);
    });

    it("supports Uint8Array metadata values", async () => {
      const customData = new Uint8Array([1, 2, 3, 4]);
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        metadata: { "custom.key": customData },
      });
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      const storedData = header.meta.get("custom.key");
      assert(storedData, "custom.key metadata should be present");
      assertEquals(storedData, customData);
    });

    it("supports Map metadata input", async () => {
      const metadataMap = new Map<string, Uint8Array>();
      metadataMap.set("app.version", encodeString("1.0.0"));
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        metadata: metadataMap,
      });
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      const version = header.meta.get("app.version");
      assert(version, "app.version metadata should be present");
      assertEquals(decodeString(version), "1.0.0");
    });

    it("rejects reserved metadata keys", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            metadata: { "avro.schema": "override" },
          }),
        Error,
        "reserved",
      );
    });

    it("rejects a metadata key that starts with avro.", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            metadata: { "avro.custom": "mine" },
          }),
        Error,
        'Metadata key "avro.custom" is reserved: keys that start with "avro." cannot be set.',
      );
    });

    it("accepts an empty metadata key", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        metadata: { "": "empty key" },
      });
      await writer.close();

      const header = await createParser(buffer).getHeader();
      assertEquals(header.meta.get(""), encodeString("empty key"));
    });

    it("rejects a metadata key that is not a string", () => {
      const buffer = new CollectingWritableBuffer();
      assertThrows(
        () =>
          new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            metadata: new Map([[1 as unknown as string, new Uint8Array()]]),
          }),
        Error,
        "Metadata keys must be strings.",
      );
    });
  });

  describe("Record writing tests", () => {
    it("writes header and records with default codec", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      assertEquals(header.meta.get("avro.codec"), undefined);

      const records = await collectRecords(parser);
      assertEquals(records, SAMPLE_RECORDS);
    });

    it("supports deflate codec when compression APIs are available", async () => {
      if (
        typeof CompressionStream === "undefined" ||
        typeof DecompressionStream === "undefined"
      ) {
        // Environment does not support compression streams; skip test.
        return;
      }

      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        codec: "deflate",
      });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      const codec = header.meta.get("avro.codec");
      assert(codec, "avro.codec metadata should be present for deflate");
      assertEquals(decodeString(codec), "deflate");

      const records = await collectRecords(parser);
      assertEquals(records, SAMPLE_RECORDS);
    });

    it("automatically flushes when record exceeds block size", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        blockSize: 1, // Very small block size
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.close();

      const parser = createParser(buffer);
      const records = await collectRecords(parser);
      assertEquals(records, [SAMPLE_RECORDS[0]]);
    });

    it("cannot be used by a record that is being written", async () => {
      for (const use of ["append", "flushBlock", "close"] as const) {
        const buffer = new CollectingWritableBuffer();
        const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
        let nested: Promise<void> | undefined;
        const nosy = {
          id: 2,
          get name() {
            nested ??= assertRejects(
              () => writer[use](SAMPLE_RECORDS[2]),
              Error,
              "is in the middle of",
            ).then(() => {});
            return "nosy";
          },
        };
        await writer.append(SAMPLE_RECORDS[0]);
        await writer.append(nosy);
        await nested;
        await writer.close();
        assertEquals(
          await collectRecords(createParser(buffer)),
          [SAMPLE_RECORDS[0], { id: 2, name: "nosy" }],
        );
      }
    });

    it("keeps the block intact when writing a record fails", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      await writer.append(SAMPLE_RECORDS[0]);
      // Fails once its id has been written, though its values are valid.
      let reads = 0;
      const changing = {
        id: 9,
        get name() {
          if (reads++ === 0) {
            throw new TypeError("not ready");
          }
          return "good";
        },
      };
      await assertRejects(() => writer.append(changing), TypeError);
      await writer.append(SAMPLE_RECORDS[1]);
      await writer.close();
      assertEquals(
        await collectRecords(createParser(buffer)),
        SAMPLE_RECORDS.slice(0, 2),
      );
    });

    it("releases the memory of an unusually large block", async () => {
      using clear = spy(DirectSyncWritableTap.prototype, "clear");
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1000,
      });
      await writer.append({ id: 1, name: "x".repeat(100_000) });
      await writer.append({ id: 2, name: "small" });
      await writer.close();
      // Once for the large block, and once for the small one after it.
      assertEquals(clear.calls.length, 2);
      const block = clear.calls[0].self as DirectSyncWritableTap;
      assertEquals(block.capacity < 5000, true);
    });

    it("throws when appending invalid record", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      await assertRejects(
        () => writer.append({ invalidField: "value" }),
        Error,
        "Record does not conform to the schema.",
      );
      assertEquals(buffer.toArrayBuffer().byteLength, 0);
    });

    it("accepts custom encoders", async () => {
      let encoderCalled = false;
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        codec: "custom",
        encoders: {
          "custom": {
            // deno-lint-ignore require-await
            encode: async (data: Uint8Array) => {
              encoderCalled = true;
              return data; // Pass through
            },
          },
        },
      });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }
      await writer.close();

      assert(encoderCalled, "Custom encoder should have been called");

      const parser = new AvroFileParser(buffer.toArrayBuffer(), {
        decoders: {
          "custom": {
            // deno-lint-ignore require-await
            decode: async (data: Uint8Array) => data, // Pass through
          },
        },
      });
      const records = await collectRecords(parser);
      assertEquals(records, SAMPLE_RECORDS);
    });
  });

  describe("Overlapping calls", () => {
    const RECORDS = Array.from({ length: 50 }, (_, i) => ({
      id: i,
      name: `record ${i}`,
    }));

    for (const codec of ["null", "deflate"]) {
      // From one record per block to all records in the last block.
      for (const blockSize of [1, 40, 64000]) {
        it(`keeps records in order (${codec}, blocks of ${blockSize})`, async () => {
          const buffer = new CollectingWritableBuffer();
          const writer = new AvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            codec,
            blockSize,
          });
          await Promise.all([
            ...RECORDS.map((record) => writer.append(record)),
            writer.flushBlock(),
            writer.close(),
            writer.close(),
          ]);
          assertEquals(await collectRecords(createParser(buffer)), RECORDS);
        });
      }
    }

    it("writes a record as it was when it was appended", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      const reused = { id: 0, name: "reused" };
      const appends = [];
      for (reused.id = 1; reused.id <= 3; reused.id++) {
        appends.push(writer.append(reused));
      }
      await Promise.all(appends);
      await writer.close();
      assertEquals(
        await collectRecords(createParser(buffer)),
        [1, 2, 3].map((id) => ({ id, name: "reused" })),
      );
    });

    it("rejects records once closing has started", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      const closing = writer.close();
      await assertRejects(
        () => writer.append(SAMPLE_RECORDS[0]),
        Error,
        "Avro writer is already closed.",
      );
      await closing;
    });

    it("waits in append() until all earlier blocks are written", async () => {
      const buffer = new CollectingWritableBuffer();
      const gates = [0, 1].map(() => Promise.withResolvers<void>());
      const written: number[] = [];
      let encoded = 0;
      const writer = new AvroFileWriter(buffer, {
        schema: "int",
        codec: "slow",
        encoders: {
          slow: {
            encode: async (data) => {
              await gates[encoded++]?.promise;
              return data;
            },
          },
        },
        onBlock: () => written.push(written.length),
      });
      // Enough turns for everything that can go on by itself.
      const settle = () => new Promise((resolve) => setTimeout(resolve));

      await writer.append(1);
      const flushes = [writer.flushBlock()];
      const second = writer.append(2);
      flushes.push(writer.flushBlock());
      let isDone = false;
      // This one only goes into the block that is being filled.
      const third = writer.append(3).then(() => {
        isDone = true;
      });

      await settle();
      assertEquals([written.length, isDone], [0, false]);
      gates[0]!.resolve();
      await settle();
      assertEquals([written.length, isDone], [1, false]);
      gates[1]!.resolve();
      await third;
      assertEquals(written.length, 2);
      await Promise.all([...flushes, second]);

      // With nothing left to write, it does not wait for a next block.
      await writer.append(4);
      assertEquals(written.length, 2);
      await writer.close();
      assertEquals(written.length, 3);
    });

    it("writes nothing more after the header failed", async () => {
      const buffer = new CollectingWritableBuffer();
      let failures = 1;
      const flaky: IWritableBuffer = {
        appendBytes: async (data) => {
          if (failures-- > 0) {
            throw new Error("output failed");
          }
          await buffer.appendBytes(data);
        },
        isValid: () => Promise.resolve(true),
        canAppendMore: () => Promise.resolve(true),
      };
      const writer = new AvroFileWriter(flaky, { schema: SIMPLE_SCHEMA });
      const [record] = SAMPLE_RECORDS;
      await assertRejects(() => writer.append(record), Error, "output failed");
      await assertRejects(() => writer.close(), Error, "output failed");
      await assertRejects(() => writer.append(record), Error, "output failed");
      assertEquals(buffer.toArrayBuffer().byteLength, 0);
    });

    it("writes nothing more after a block failed", async () => {
      const buffer = new CollectingWritableBuffer();
      let encoded = 0;
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        codec: "flaky",
        encoders: {
          flaky: {
            // deno-lint-ignore require-await
            encode: async (data) => {
              if (++encoded === 2) {
                throw new Error("encoder failed");
              }
              return data;
            },
          },
        },
      });
      await writer.append(SAMPLE_RECORDS[0]);
      const { byteLength } = buffer.toArrayBuffer();
      const calls = [
        writer.append(SAMPLE_RECORDS[1]),
        writer.append(SAMPLE_RECORDS[2]),
        writer.close(),
      ];
      for (const call of calls) {
        await assertRejects(() => call, Error, "encoder failed");
      }
      // Still the case once the failure is over, although it is closed as well.
      const [record] = SAMPLE_RECORDS;
      await assertRejects(() => writer.append(record), Error, "encoder failed");
      await assertRejects(() => writer.flushBlock(), Error, "encoder failed");
      await assertRejects(() => writer.close(), Error, "encoder failed");
      assertEquals(encoded, 2);
      assertEquals(buffer.toArrayBuffer().byteLength, byteLength);
    });
  });

  describe("Lifecycle tests", () => {
    it("handles double close gracefully", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }
      await writer.close();
      await writer.close(); // Should not error

      const parser = createParser(buffer);
      const records = await collectRecords(parser);
      assertEquals(records, SAMPLE_RECORDS);
    });

    it("throws when appending after close", async () => {
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      await writer.close();
      await assertRejects(
        () => writer.append(SAMPLE_RECORDS[0]),
        Error,
        "Avro writer is already closed.",
      );
    });
  });

  describe("Sync marker tests", () => {
    it("uses predefined sync marker", async () => {
      const customSyncMarker = new Uint8Array(16);
      customSyncMarker.set([
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        9,
        10,
        11,
        12,
        13,
        14,
        15,
        16,
      ]);

      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        syncMarker: customSyncMarker,
      });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }
      await writer.close();

      const parser = createParser(buffer);
      const header = await parser.getHeader();
      assertEquals(header.sync, customSyncMarker);
    });
  });

  describe("onBlock", () => {
    it("reports the block that flushBlock() writes", async () => {
      const blocks: BlockInfo[] = [];
      const buffer = new CollectingWritableBuffer();
      const writer = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => blocks.push(block),
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.append(SAMPLE_RECORDS[1]);
      await writer.flushBlock();

      assertEquals(blocks.map((block) => block.count), [2]);
      assertEquals(blocks[0].end, buffer.toArrayBuffer().byteLength);
    });

    it("reports the blocks that append() writes", async () => {
      const counts: number[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        onBlock: (block) => counts.push(block.count),
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.append(SAMPLE_RECORDS[1]);

      assertEquals(counts, [1, 1]);
    });

    it("reports the block that close() writes", async () => {
      const counts: number[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => counts.push(block.count),
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.close();

      assertEquals(counts, [1]);
    });

    it("reports nothing when there are no records", async () => {
      const blocks: BlockInfo[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => blocks.push(block),
      });
      await writer.flushBlock();
      await writer.close();

      assertEquals(blocks, []);
    });

    it("starts after the header, and each block where the last one ended", async () => {
      const header = new CollectingWritableBuffer();
      await new AvroFileWriter(header, { schema: SIMPLE_SCHEMA }).close();
      const blocks: BlockInfo[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        onBlock: (block) => blocks.push(block),
      });
      for (const record of SAMPLE_RECORDS) {
        await writer.append(record);
      }

      assertEquals(
        blocks.map((block) => block.offset),
        [header.toArrayBuffer().byteLength, blocks[0].end, blocks[1].end],
      );
    });

    it("is not called for a block that could not be written", async () => {
      const blocks: BlockInfo[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        codec: "failing",
        encoders: {
          failing: {
            encode: () => {
              throw new Error("encoder failed");
            },
          },
        },
        onBlock: (block) => blocks.push(block),
      });
      await writer.append(SAMPLE_RECORDS[0]);

      await assertRejects(() => writer.close(), Error, "encoder failed");
      assertEquals(blocks, []);
    });

    it("stops the writer when it throws", async () => {
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          throw new Error("index is full");
        },
      });
      await writer.append(SAMPLE_RECORDS[0]);

      await assertRejects(() => writer.flushBlock(), Error, "index is full");
      await assertRejects(
        () => writer.append(SAMPLE_RECORDS[1]),
        Error,
        "index is full",
      );
    });

    it("can append a record", async () => {
      const buffer = new CollectingWritableBuffer();
      let count = 0;
      let appended: Promise<void> | undefined;
      const writer: AvroFileWriter = new AvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          if (++count === 1) {
            appended = writer.append(SAMPLE_RECORDS[1]);
          }
        },
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.flushBlock();
      await appended;
      await writer.close();

      assertEquals(
        await collectRecords(createParser(buffer)),
        SAMPLE_RECORDS.slice(0, 2),
      );
    });

    it("is not called with the writer as its this", async () => {
      const values: unknown[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: function (this: unknown) {
          values.push(this);
        },
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.close();

      assertEquals(values, [undefined]);
    });

    it("cannot append a record that close() would lose", async () => {
      let refused: Promise<unknown> | undefined;
      const writer: AvroFileWriter = new AvroFileWriter(
        new CollectingWritableBuffer(),
        {
          schema: SIMPLE_SCHEMA,
          onBlock: () => {
            refused = assertRejects(
              () => writer.append(SAMPLE_RECORDS[1]),
              Error,
              "Avro writer is already closed.",
            );
          },
        },
      );
      await writer.append(SAMPLE_RECORDS[0]);
      await writer.close();

      assert(refused);
      await refused;
    });

    it("reports blocks in file order when calls overlap", async () => {
      const blocks: BlockInfo[] = [];
      const writer = new AvroFileWriter(new CollectingWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        codec: "deflate",
        onBlock: (block) => blocks.push(block),
      });
      await Promise.all([
        ...SAMPLE_RECORDS.map((record) => writer.append(record)),
        writer.close(),
      ]);

      assertEquals(
        blocks.slice(1).map((block) => block.offset),
        blocks.slice(0, -1).map((block) => block.end),
      );
      assertEquals(blocks.length, 3);
    });
  });
});
