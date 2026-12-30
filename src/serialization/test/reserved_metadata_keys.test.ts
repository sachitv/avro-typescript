import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { InMemoryWritableBuffer } from "../buffers/in_memory_buffer.ts";
import { SyncInMemoryWritableBuffer } from "../buffers/in_memory_buffer_sync.ts";
import { BLOCK_TYPE, HEADER_TYPE, MAGIC_BYTES } from "../avro_constants.ts";
import { AvroFileParser } from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import { AvroFileWriter, type MetadataInit } from "../avro_file_writer.ts";
import { SyncAvroFileWriter } from "../avro_file_writer_sync.ts";

/*
 * The Avro specification, on file metadata: 'All metadata properties that start
 * with "avro." are reserved.' This is about writing only: a file that has such
 * keys is still read.
 */
const RESERVED_KEYS = [
  "avro.schema",
  "avro.codec",
  "avro.sync",
  "avro.custom",
  "avro.",
];

const ALLOWED_KEYS = ["avro", "Avro.x", "myavro.x"];

const VALUE = new Uint8Array([1, 2]);

function inBothForms(key: string): [string, MetadataInit][] {
  return [
    ["a Map", new Map([[key, VALUE]])],
    ["a plain object", { [key]: VALUE }],
  ];
}

describe("a metadata key that starts with avro.", () => {
  for (const key of RESERVED_KEYS) {
    for (const [form, metadata] of inBothForms(key)) {
      it(`is refused: ${key} in ${form}`, () => {
        const buffer = new InMemoryWritableBuffer(new ArrayBuffer(1024));
        assertThrows(
          () => new AvroFileWriter(buffer, { schema: "int", metadata }),
          Error,
          `Metadata key "${key}" is reserved: keys that start with "avro." cannot be set.`,
        );
      });

      it(`is refused synchronously: ${key} in ${form}`, () => {
        const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1024));
        assertThrows(
          () => new SyncAvroFileWriter(buffer, { schema: "int", metadata }),
          Error,
          `Metadata key "${key}" is reserved: keys that start with "avro." cannot be set.`,
        );
      });
    }
  }
});

describe("a metadata key that only looks reserved", () => {
  for (const key of ALLOWED_KEYS) {
    it(`is written: ${key}`, async () => {
      const buffer = new InMemoryWritableBuffer(new ArrayBuffer(1024));
      const writer = new AvroFileWriter(buffer, {
        schema: "int",
        metadata: { [key]: VALUE },
      });
      await writer.close();

      const header = await new AvroFileParser(buffer.getBufferCopy())
        .getHeader();
      assertEquals(header.meta.get(key), VALUE);
    });

    it(`is written synchronously: ${key}`, () => {
      const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1024));
      new SyncAvroFileWriter(buffer, {
        schema: "int",
        metadata: { [key]: VALUE },
      }).close();

      const header = new SyncAvroFileParser(buffer.getBufferCopy())
        .getHeader();
      assertEquals(header.meta.get(key), VALUE);
    });
  }
});

// The writers refuse to make such a file, so it is put together by hand.
function fileWithKey(key: string): Uint8Array {
  const sync = new Uint8Array(16);
  const header = new Uint8Array(HEADER_TYPE.toSyncBuffer({
    magic: MAGIC_BYTES,
    meta: new Map([
      ["avro.schema", new TextEncoder().encode('"int"')],
      [key, VALUE],
    ]),
    sync,
  }));
  // One block with one record, the int 7.
  const block = new Uint8Array(BLOCK_TYPE.toSyncBuffer({
    count: 1n,
    data: new Uint8Array([14]),
    sync,
  }));
  return new Uint8Array([...header, ...block]);
}

describe("reading a file with reserved metadata keys", () => {
  for (const key of ["avro.sync", "avro.custom"]) {
    it(`reads the file and keeps ${key}`, async () => {
      const parser = new AvroFileParser(fileWithKey(key));

      const header = await parser.getHeader();
      const records = await Array.fromAsync(parser.iterRecords());

      assertEquals(header.meta.get(key), VALUE);
      assertEquals(records, [7]);
    });

    it(`reads the file synchronously and keeps ${key}`, () => {
      const parser = new SyncAvroFileParser(fileWithKey(key));

      const header = parser.getHeader();
      const records = [...parser.iterRecords()];

      assertEquals(header.meta.get(key), VALUE);
      assertEquals(records, [7]);
    });
  }
});
