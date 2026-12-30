import { assert, assertEquals, assertLess } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { deflateRawSync, inflateRawSync } from "node:zlib";
import {
  AvroReader,
  AvroWriter,
  InMemoryWritableBuffer,
  SyncAvroReader,
  SyncAvroWriter,
  type SyncAvroWriterOptions,
  SyncInMemoryWritableBuffer,
} from "../mod.ts";

// Object Container Files: "Implementations are required to support the
// following codecs: "null" and "deflate"."

const RECORDS = Array.from({ length: 3000 }, (_, i) => `record ${i}`);

function writeSync(options: Partial<SyncAvroWriterOptions>): Uint8Array {
  const buffer = new ArrayBuffer(100_000);
  const target = new SyncInMemoryWritableBuffer(buffer);
  const writer = SyncAvroWriter.toBuffer(target, {
    schema: "string",
    // For several blocks.
    blockSize: 10_000,
    ...options,
  });
  for (const record of RECORDS) {
    writer.append(record);
  }
  writer.close();
  return new Uint8Array(target.getBufferCopy());
}

describe("The deflate codec of the sync reader and writer", () => {
  it("reads a file of another library", async () => {
    const compressed = await Deno.readFile("test-data/weather-deflate.avro");
    const plain = await Deno.readFile("test-data/weather.avro");
    assertEquals(
      [...SyncAvroReader.fromBuffer(compressed).iterRecords()],
      [...SyncAvroReader.fromBuffer(plain).iterRecords()],
    );
  });

  it("reads what the async writer wrote", async () => {
    const target = new InMemoryWritableBuffer(new ArrayBuffer(100_000));
    const writer = AvroWriter.toBuffer(target, {
      schema: "string",
      codec: "deflate",
    });
    for (const record of RECORDS) {
      await writer.append(record);
    }
    await writer.close();

    const reader = SyncAvroReader.fromBuffer(target.getBufferCopy());
    assertEquals([...reader.iterRecords()], RECORDS);
  });

  it("writes what the sync reader reads", () => {
    const reader = SyncAvroReader.fromBuffer(writeSync({ codec: "deflate" }));
    assertEquals([...reader.iterRecords()], RECORDS);
  });

  it("writes what the async reader reads", async () => {
    const reader = AvroReader.fromBuffer(writeSync({ codec: "deflate" }));
    assertEquals(await Array.fromAsync(reader.iterRecords()), RECORDS);
  });

  it("names the codec in the header", () => {
    const reader = SyncAvroReader.fromBuffer(writeSync({ codec: "deflate" }));
    assertEquals(
      reader.getHeader().meta.get("avro.codec"),
      new TextEncoder().encode("deflate"),
    );
  });

  it("makes the file smaller", () => {
    assertLess(
      writeSync({ codec: "deflate" }).length,
      writeSync({ codec: "null" }).length * 0.6,
    );
  });
});

describe("A deflate codec that the caller passes", () => {
  it("is used by the sync writer", () => {
    let blocks = 0;
    const file = writeSync({
      codec: "deflate",
      encoders: {
        deflate: {
          encode: (data) => {
            blocks++;
            return deflateRawSync(data);
          },
        },
      },
    });
    assert(blocks > 1);
    assertEquals([...SyncAvroReader.fromBuffer(file).iterRecords()], RECORDS);
  });

  it("is used by the sync reader", () => {
    let blocks = 0;
    const reader = SyncAvroReader.fromBuffer(writeSync({ codec: "deflate" }), {
      decoders: {
        deflate: {
          decode: (data) => {
            blocks++;
            return inflateRawSync(data);
          },
        },
      },
    });
    assertEquals([...reader.iterRecords()], RECORDS);
    assert(blocks > 1);
  });
});
