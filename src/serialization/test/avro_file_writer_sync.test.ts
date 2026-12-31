import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { spy, stub } from "@std/testing/mock";
import process from "node:process";
import { DirectSyncWritableTap } from "../direct_writable_tap_sync.ts";
import { SyncInMemoryWritableBuffer } from "../buffers/in_memory_buffer_sync.ts";
import {
  SyncAvroFileWriter,
  type SyncAvroWriterOptions,
} from "../avro_file_writer_sync.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import type { BlockInfo } from "../block_info.ts";
import type { SyncAvroFileParserOptions } from "../avro_file_parser_sync.ts";
import { SyncChunkSinkBuffer } from "../streams/chunk_sink_buffer_sync.ts";
import { SyncBytesChunkSink } from "../streams/bytes_chunk_sink_sync.ts";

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

function createWritableBuffer(size = 8192): SyncInMemoryWritableBuffer {
  return new SyncInMemoryWritableBuffer(new ArrayBuffer(size));
}

function toBytes(buffer: SyncInMemoryWritableBuffer): ArrayBuffer {
  return buffer.getBufferCopy();
}

function collectRecords(
  buffer: SyncInMemoryWritableBuffer,
  parserOptions?: SyncAvroFileParserOptions,
): unknown[] {
  const parser = new SyncAvroFileParser(
    toBytes(buffer),
    parserOptions,
  );
  return Array.from(parser.iterRecords());
}

describe("SyncAvroFileWriter", () => {
  it("writes reused and recursive named types so the file reads back", () => {
    const schema = {
      type: "record",
      name: "test.Shipment",
      fields: [
        { name: "origin", type: { type: "fixed", name: "Code", size: 3 } },
        { name: "destination", type: "Code" },
        {
          name: "route",
          type: {
            type: "record",
            name: "Stop",
            fields: [
              { name: "code", type: "Code" },
              { name: "next", type: ["null", "Stop"] },
            ],
          },
        },
      ],
    } as const;
    const code = (text: string) => new TextEncoder().encode(text);
    const records = [{
      origin: code("SFO"),
      destination: code("JFK"),
      route: {
        code: code("SFO"),
        next: {
          "test.Stop": {
            code: code("ORD"),
            next: { "test.Stop": { code: code("JFK"), next: null } },
          },
        },
      },
    }];
    const buffer = createWritableBuffer();
    const writer = new SyncAvroFileWriter(buffer, { schema });
    for (const record of records) {
      writer.append(record);
    }
    writer.close();

    const parser = new SyncAvroFileParser(toBytes(buffer));
    const embedded = JSON.parse(
      new TextDecoder().decode(parser.getHeader().meta.get("avro.schema")),
    );

    assertEquals(embedded.fields[1].type, "test.Code");
    assertEquals(embedded.fields[2].type.fields[1].type, ["null", "test.Stop"]);
    assertEquals(Array.from(parser.iterRecords()), records);
  });

  it("writes an enum field's schema so the file reads back", () => {
    const schema = {
      type: "record",
      name: "test.WithEnum",
      fields: [
        { name: "id", type: "int" },
        {
          name: "kind",
          type: { type: "enum", name: "Kind", symbols: ["A", "B"] },
        },
      ],
    } as const;
    const records = [{ id: 1, kind: "B" }, { id: 2, kind: "A" }];
    const buffer = createWritableBuffer();
    const writer = new SyncAvroFileWriter(buffer, { schema });
    for (const record of records) {
      writer.append(record);
    }
    writer.close();

    const parser = new SyncAvroFileParser(toBytes(buffer));
    const embedded = JSON.parse(
      new TextDecoder().decode(parser.getHeader().meta.get("avro.schema")),
    );

    assertEquals(embedded.fields[1].type, {
      name: "test.Kind",
      type: "enum",
      symbols: ["A", "B"],
    });
    assertEquals(Array.from(parser.iterRecords()), records);
  });

  describe("constructor validation", () => {
    it("requires a schema", () => {
      const buffer = createWritableBuffer();
      assertThrows(
        () =>
          new SyncAvroFileWriter(
            buffer,
            undefined as unknown as SyncAvroWriterOptions,
          ),
        Error,
        "requires a schema",
      );
    });

    it("rejects invalid block sizes", () => {
      const buffer = createWritableBuffer();
      for (const blockSize of [-1, 0, 1.5, Infinity]) {
        assertThrows(
          () =>
            new SyncAvroFileWriter(buffer, {
              schema: SIMPLE_SCHEMA,
              blockSize,
            }),
          RangeError,
        );
      }
    });

    it("rejects invalid sync marker length", () => {
      const buffer = createWritableBuffer();
      assertThrows(
        () =>
          new SyncAvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            syncMarker: new Uint8Array(4),
          }),
        Error,
        "Sync marker must be",
      );
    });

    it("rejects overriding built-in encoders", () => {
      const buffer = createWritableBuffer();
      assertThrows(
        () =>
          new SyncAvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            encoders: { "null": { encode: (data) => data } },
          }),
        Error,
        "Cannot override built-in encoder",
      );
    });

    it("throws when codec has no encoder", () => {
      const buffer = createWritableBuffer();
      assertThrows(
        () =>
          new SyncAvroFileWriter(buffer, {
            schema: SIMPLE_SCHEMA,
            codec: "custom",
          }),
        Error,
        "Unsupported codec: custom",
      );
    });
  });

  describe("schema metadata", () => {
    it("keeps the sign of a default of -0", () => {
      const buffer = createWritableBuffer();
      new SyncAvroFileWriter(buffer, {
        schema: {
          type: "record",
          name: "R",
          fields: [{ name: "f", type: "double", default: -0 }],
        },
      }).close();

      const header = new SyncAvroFileParser(toBytes(buffer)).getHeader();
      const schema = new TextDecoder().decode(header.meta.get("avro.schema"));
      assert(schema.includes('"default":-0.0'), schema);
    });
  });

  describe("sparse array defaults", () => {
    it("writes the holes of an array default as null", () => {
      const buffer = createWritableBuffer();
      new SyncAvroFileWriter(buffer, {
        schema: {
          type: "record",
          name: "R",
          fields: [{
            name: "f",
            type: { type: "array", items: "null" },
            default: new Array(2),
          }],
        },
      }).close();

      const header = new SyncAvroFileParser(toBytes(buffer)).getHeader();
      const schema = new TextDecoder().decode(header.meta.get("avro.schema"));
      assertEquals(JSON.parse(schema).fields[0].default, [null, null]);
    });
  });

  describe("writing behavior", () => {
    it("round-trips sample records", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      for (const record of SAMPLE_RECORDS) {
        writer.append(record);
      }
      writer.close();

      const records = collectRecords(buffer);
      assertEquals(records, SAMPLE_RECORDS);
    });

    it("auto flushes when block size is exceeded", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.append(SAMPLE_RECORDS[1]);
      writer.close();

      const records = collectRecords(buffer);
      assertEquals(records.length, 2);
    });

    it("flushBlock writes pending data and no-ops when empty", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      writer.flushBlock(); // no pending data
      writer.append(SAMPLE_RECORDS[0]);
      writer.flushBlock();
      writer.close();

      const records = collectRecords(buffer);
      assertEquals(records, [SAMPLE_RECORDS[0]]);
    });

    it("close is idempotent and prevents further writes", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      writer.close();
      writer.close();
      assertThrows(
        () => writer.append(SAMPLE_RECORDS[0]),
        Error,
        "already closed",
      );
    });

    it("writes nothing more after a block failed", () => {
      const buffer = createWritableBuffer();
      let encoded = 0;
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        codec: "flaky",
        encoders: {
          flaky: {
            encode: (data) => {
              if (++encoded === 2) {
                throw new Error("encoder failed");
              }
              return data;
            },
          },
        },
      });
      writer.append(SAMPLE_RECORDS[0]);
      const { byteLength } = toBytes(buffer);
      const calls = [
        () => writer.append(SAMPLE_RECORDS[1]),
        () => writer.append(SAMPLE_RECORDS[2]),
        () => writer.flushBlock(),
        () => writer.close(),
      ];
      for (const call of calls) {
        assertThrows(call, Error, "encoder failed");
      }
      assertEquals(encoded, 2);
      assertEquals(toBytes(buffer).byteLength, byteLength);
    });

    it("writes nothing more after the header failed", () => {
      const buffer = createWritableBuffer();
      let failures = 1;
      const flaky = {
        appendBytes: (data: Uint8Array) => {
          if (failures-- > 0) {
            throw new Error("output failed");
          }
          buffer.appendBytes(data);
        },
        appendBytesFrom: (data: Uint8Array, offset: number, length: number) =>
          flaky.appendBytes(data.subarray(offset, offset + length)),
        isValid: () => true,
        canAppendMore: () => true,
      };
      const writer = new SyncAvroFileWriter(flaky, { schema: SIMPLE_SCHEMA });
      for (let i = 0; i < 2; i++) {
        assertThrows(
          () => writer.append(SAMPLE_RECORDS[0]),
          Error,
          "output failed",
        );
      }
      assertThrows(() => writer.close(), Error, "output failed");
      assertEquals(toBytes(buffer).byteLength, 0);
    });

    it("cannot be used by a record that is being written", () => {
      for (const use of ["append", "flushBlock", "close"] as const) {
        const buffer = createWritableBuffer();
        const writer = new SyncAvroFileWriter(buffer, {
          schema: SIMPLE_SCHEMA,
        });
        const nosy = {
          id: 9,
          get name() {
            writer[use](SAMPLE_RECORDS[2]);
            return "nosy";
          },
        };
        writer.append(SAMPLE_RECORDS[0]);
        assertThrows(() => writer.append(nosy), Error, "is in the middle of");
        writer.append(SAMPLE_RECORDS[1]);
        writer.close();
        assertEquals(collectRecords(buffer), SAMPLE_RECORDS.slice(0, 2));
      }
    });

    it("keeps the block intact when writing a record fails", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      writer.append(SAMPLE_RECORDS[0]);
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
      assertThrows(() => writer.append(changing), TypeError);
      writer.append(SAMPLE_RECORDS[1]);
      writer.close();
      assertEquals(collectRecords(buffer), SAMPLE_RECORDS.slice(0, 2));
    });

    it("releases the memory of an unusually large block", () => {
      using clear = spy(DirectSyncWritableTap.prototype, "clear");
      const writer = new SyncAvroFileWriter(createWritableBuffer(200_000), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1000,
      });
      writer.append({ id: 1, name: "x".repeat(100_000) });
      writer.append({ id: 2, name: "small" });
      writer.close();
      // Once for the large block, and once for the small one after it.
      assertEquals(clear.calls.length, 2);
      const block = clear.calls[0].self as DirectSyncWritableTap;
      assertEquals(block.capacity < 5000, true);
    });

    it("rejects invalid records", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      assertThrows(
        () => writer.append({ bad: true }),
        Error,
        "Record does not conform",
      );
      assertEquals(toBytes(buffer).byteLength, 0);
    });

    it("writes header when no records appended", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, { schema: SIMPLE_SCHEMA });
      writer.close();
      const parser = new SyncAvroFileParser(toBytes(buffer));
      const header = parser.getHeader();
      assertEquals(header.magic.length, 4);
      assertEquals(Array.from(parser.iterRecords()).length, 0);
    });

    it("uses provided sync marker", () => {
      const buffer = createWritableBuffer();
      const marker = new Uint8Array(16);
      marker.fill(0x9a);
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        syncMarker: marker,
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      const parser = new SyncAvroFileParser(toBytes(buffer));
      const header = parser.getHeader();
      assertEquals(header.sync, marker);
    });

    it("accepts metadata map entries and string/object entries", () => {
      const mapMeta = new Map<string, Uint8Array>();
      mapMeta.set("producer", new TextEncoder().encode("sync-tests"));
      mapMeta.set("payload", new Uint8Array([1, 2, 3]));
      const bufferMap = createWritableBuffer();
      const writerMap = new SyncAvroFileWriter(bufferMap, {
        schema: SIMPLE_SCHEMA,
        metadata: mapMeta,
      });
      writerMap.close();

      const headerMap = new SyncAvroFileParser(toBytes(bufferMap))
        .getHeader();
      assertEquals(
        new TextDecoder().decode(headerMap.meta.get("producer")),
        "sync-tests",
      );
      assertEquals(headerMap.meta.get("payload"), new Uint8Array([1, 2, 3]));

      const bufferObj = createWritableBuffer();
      const writerObj = new SyncAvroFileWriter(bufferObj, {
        schema: SIMPLE_SCHEMA,
        metadata: { note: "object-meta" },
      });
      writerObj.close();
      const headerObj = new SyncAvroFileParser(toBytes(bufferObj))
        .getHeader();
      assertEquals(
        new TextDecoder().decode(headerObj.meta.get("note")),
        "object-meta",
      );
      assertThrows(
        () =>
          new SyncAvroFileWriter(createWritableBuffer(), {
            schema: SIMPLE_SCHEMA,
            metadata: { "avro.schema": "bad" },
          }),
        Error,
        "reserved",
      );
    });

    it("rejects a metadata key that starts with avro.", () => {
      assertThrows(
        () =>
          new SyncAvroFileWriter(createWritableBuffer(), {
            schema: SIMPLE_SCHEMA,
            metadata: { "avro.custom": "mine" },
          }),
        Error,
        'Metadata key "avro.custom" is reserved: keys that start with "avro." cannot be set.',
      );
    });

    it("accepts an empty metadata key", () => {
      const buffer = createWritableBuffer();
      new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        metadata: { "": "empty key" },
      }).close();

      const header = new SyncAvroFileParser(toBytes(buffer)).getHeader();
      assertEquals(
        header.meta.get(""),
        new TextEncoder().encode("empty key"),
      );
    });

    it("rejects a metadata key that is not a string", () => {
      assertThrows(
        () =>
          new SyncAvroFileWriter(createWritableBuffer(), {
            schema: SIMPLE_SCHEMA,
            metadata: new Map([[1 as unknown as string, new Uint8Array()]]),
          }),
        Error,
        "Metadata keys must be strings.",
      );
    });

    it("writes to sync stream adapters", () => {
      const sink = new SyncBytesChunkSink(new Uint8Array(4096));
      const adapter = new SyncChunkSinkBuffer(sink);
      const writer = new SyncAvroFileWriter(adapter, { schema: SIMPLE_SCHEMA });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();
      adapter.close();
      const bytes = sink.toUint8Array().slice();
      const parser = new SyncAvroFileParser(bytes);
      const records = Array.from(parser.iterRecords());
      assertEquals(records, [SAMPLE_RECORDS[0]]);
    });

    it("writes the deflate codec", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        codec: "deflate",
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      assertEquals(collectRecords(buffer), [SAMPLE_RECORDS[0]]);
    });

    it("refuses deflate at once in a runtime without zlib", () => {
      using _ = stub(process, "getBuiltinModule", () => undefined);
      assertThrows(
        () =>
          new SyncAvroFileWriter(createWritableBuffer(), {
            schema: SIMPLE_SCHEMA,
            codec: "deflate",
          }),
        Error,
        'This runtime has no synchronous "deflate".',
      );
    });

    it("uses a custom deflate encoder instead of its own", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        codec: "deflate",
        encoders: { "deflate": { encode: (data) => data } },
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      // The block is not compressed, so the built-in decoder would refuse it.
      const records = collectRecords(buffer, {
        decoders: { "deflate": { decode: (data) => data } },
      });
      assertEquals(records, [SAMPLE_RECORDS[0]]);
    });

    it("supports custom codecs via encoders/decoders", () => {
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        codec: "custom",
        encoders: { "custom": { encode: (data) => data } },
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      const records = collectRecords(buffer, {
        decoders: { "custom": { decode: (data) => data } },
      });
      assertEquals(records, [SAMPLE_RECORDS[0]]);
    });
  });

  describe("onBlock", () => {
    it("reports the block that flushBlock() writes", () => {
      const blocks: BlockInfo[] = [];
      const buffer = createWritableBuffer();
      const writer = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => blocks.push(block),
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.append(SAMPLE_RECORDS[1]);
      writer.flushBlock();

      assertEquals(blocks.map((block) => block.count), [2]);
      assertEquals(blocks[0].end, toBytes(buffer).byteLength);
    });

    it("reports the blocks that append() writes", () => {
      const counts: number[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        onBlock: (block) => counts.push(block.count),
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.append(SAMPLE_RECORDS[1]);

      assertEquals(counts, [1, 1]);
    });

    it("reports the block that close() writes", () => {
      const counts: number[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => counts.push(block.count),
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      assertEquals(counts, [1]);
    });

    it("reports nothing when there are no records", () => {
      const blocks: BlockInfo[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: (block) => blocks.push(block),
      });
      writer.flushBlock();
      writer.close();

      assertEquals(blocks, []);
    });

    it("starts after the header, and each block where the last one ended", () => {
      const header = createWritableBuffer();
      new SyncAvroFileWriter(header, { schema: SIMPLE_SCHEMA }).close();
      const blocks: BlockInfo[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        blockSize: 1,
        onBlock: (block) => blocks.push(block),
      });
      for (const record of SAMPLE_RECORDS) {
        writer.append(record);
      }

      assertEquals(
        blocks.map((block) => block.offset),
        [toBytes(header).byteLength, blocks[0].end, blocks[1].end],
      );
    });

    it("is not called for a block that could not be written", () => {
      const blocks: BlockInfo[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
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
      writer.append(SAMPLE_RECORDS[0]);

      assertThrows(() => writer.close(), Error, "encoder failed");
      assertEquals(blocks, []);
    });

    it("stops the writer when it throws", () => {
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          throw new Error("index is full");
        },
      });
      writer.append(SAMPLE_RECORDS[0]);

      assertThrows(() => writer.flushBlock(), Error, "index is full");
      assertThrows(
        () => writer.append(SAMPLE_RECORDS[1]),
        Error,
        "index is full",
      );
    });

    it("can append a record", () => {
      const buffer = createWritableBuffer();
      let count = 0;
      const writer: SyncAvroFileWriter = new SyncAvroFileWriter(buffer, {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          if (++count === 1) {
            writer.append(SAMPLE_RECORDS[1]);
          }
        },
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.flushBlock();
      writer.close();

      assertEquals(collectRecords(buffer), SAMPLE_RECORDS.slice(0, 2));
    });

    it("is not called with the writer as its this", () => {
      const values: unknown[] = [];
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: function (this: unknown) {
          values.push(this);
        },
      });
      writer.append(SAMPLE_RECORDS[0]);
      writer.close();

      assertEquals(values, [undefined]);
    });

    it("cannot append a record that close() would lose", () => {
      const writer: SyncAvroFileWriter = new SyncAvroFileWriter(
        createWritableBuffer(),
        {
          schema: SIMPLE_SCHEMA,
          onBlock: () => writer.append(SAMPLE_RECORDS[1]),
        },
      );
      writer.append(SAMPLE_RECORDS[0]);

      assertThrows(
        () => writer.close(),
        Error,
        "Avro writer is already closed.",
      );
    });

    it("stops close() again when it threw there before", () => {
      const writer = new SyncAvroFileWriter(createWritableBuffer(), {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          throw new Error("index is full");
        },
      });
      writer.append(SAMPLE_RECORDS[0]);

      assertThrows(() => writer.close(), Error, "index is full");
      assertThrows(() => writer.close(), Error, "index is full");
    });
  });
});
