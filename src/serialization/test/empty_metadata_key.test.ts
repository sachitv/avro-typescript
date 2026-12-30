import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { InMemoryWritableBuffer } from "../buffers/in_memory_buffer.ts";
import { SyncInMemoryWritableBuffer } from "../buffers/in_memory_buffer_sync.ts";
import { AvroFileParser } from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import { AvroFileWriter, type MetadataInit } from "../avro_file_writer.ts";
import { SyncAvroFileWriter } from "../avro_file_writer_sync.ts";

/*
 * The Avro specification: "Files may include arbitrary user-specified
 * metadata", written as {"type": "map", "values": "bytes"}. The empty string is
 * a key of such a map.
 */
const VALUE = new Uint8Array([1, 2]);

const INPUTS: [string, MetadataInit][] = [
  ["a Map", new Map([["", VALUE]])],
  ["a plain object", { "": VALUE }],
];

describe("an empty metadata key", () => {
  for (const [form, metadata] of INPUTS) {
    it(`is written when given in ${form}`, async () => {
      const buffer = new InMemoryWritableBuffer(new ArrayBuffer(1024));
      const writer = new AvroFileWriter(buffer, { schema: "int", metadata });
      await writer.close();

      const header = await new AvroFileParser(buffer.getBufferCopy())
        .getHeader();
      assertEquals(header.meta.get(""), VALUE);
    });

    it(`is written synchronously when given in ${form}`, () => {
      const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1024));
      new SyncAvroFileWriter(buffer, { schema: "int", metadata }).close();

      const header = new SyncAvroFileParser(buffer.getBufferCopy())
        .getHeader();
      assertEquals(header.meta.get(""), VALUE);
    });
  }
});
