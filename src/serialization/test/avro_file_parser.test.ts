import { assert, assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  AvroFileParser,
  BLOCK_TYPE,
  HEADER_TYPE,
} from "../avro_file_parser.ts";
import { InMemoryWritableBuffer } from "../buffers/in_memory_buffer.ts";
import {
  InvalidHeaderError,
  InvalidMagicError,
  SyncMismatchError,
  TruncatedFileError,
  UnsupportedCodecError,
} from "../container/errors.ts";
import { WritableTap } from "../tap.ts";
import { createType } from "../../type/create_type.ts";
import type { ParsedAvroHeader } from "../avro_file_parser.ts";
import { SyncAvroFileParser } from "../avro_file_parser_sync.ts";
import { SyncAvroFileWriter } from "../avro_file_writer_sync.ts";
import { SyncInMemoryWritableBuffer } from "../buffers/in_memory_buffer_sync.ts";

/**
 * Expected weather records from the weather.avro test file.
 * Note: Avro long type is decoded as BigInt in TypeScript.
 */
const EXPECTED_WEATHER_RECORDS = [
  { station: "011990-99999", time: -619524000000n, temp: 0 },
  { station: "011990-99999", time: -619506000000n, temp: 22 },
  { station: "011990-99999", time: -619484400000n, temp: -11 },
  { station: "012650-99999", time: -655531200000n, temp: 111 },
  { station: "012650-99999", time: -655509600000n, temp: 78 },
];

const WEATHER_READER_SCHEMA = {
  type: "record",
  name: "test.Weather",
  fields: [
    { name: "station", type: "string" },
    { name: "temp", type: "int" },
  ],
} as const;

const EXPECTED_WEATHER_STATION_TEMP_RECORDS = EXPECTED_WEATHER_RECORDS.map(
  ({ station, temp }) => ({ station, temp }),
);

/**
 * Load the weather.avro test file data.
 */
async function loadWeatherAvroFile(): Promise<Uint8Array> {
  return await Deno.readFile("test-data/weather.avro");
}

/**
 * Verify that header has expected weather.avro properties.
 */
function assertWeatherHeader(header: ParsedAvroHeader): void {
  assertEquals(typeof header, "object");
  assertEquals(header.magic.length, 4);
  assertEquals(header.sync.length, 16);
  const schemaJson = header.meta.get("avro.schema");
  assert(schemaJson);
  const schema = JSON.parse(new TextDecoder().decode(schemaJson));
  assertEquals(typeof schema, "object");
  const codec = header.meta.get("avro.codec");
  assertEquals(codec ? new TextDecoder().decode(codec) : undefined, "null");
}

/**
 * Verify that records match expected weather data.
 */
function assertWeatherRecords(records: unknown[]): void {
  assertEquals(records.length, 5);

  for (let i = 0; i < records.length; i++) {
    const record = records[i] as Record<string, unknown>;
    const expected = EXPECTED_WEATHER_RECORDS[i];
    assertEquals(record.station, expected.station);
    assertEquals(record.time, expected.time);
    assertEquals(record.temp, expected.temp);
  }
}

function assertWeatherStationTempRecords(records: unknown[]): void {
  assertEquals(records.length, 5);

  for (let i = 0; i < records.length; i++) {
    const record = records[i] as Record<string, unknown>;
    const expected = EXPECTED_WEATHER_STATION_TEMP_RECORDS[i];
    assertEquals(Object.keys(record).sort(), ["station", "temp"]);
    assertEquals(record.station, expected.station);
    assertEquals(record.temp, expected.temp);
  }
}

describe("AvroFileParser", () => {
  it("should parse header from weather.avro file", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer);

    const header = await parser.getHeader();
    assertWeatherHeader(header);
  });

  it("should iterate records from weather.avro file", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer);

    const records = [];
    for await (const record of parser.iterRecords()) {
      records.push(record);
    }
    assertWeatherRecords(records);
  });

  it("should iterate records with a reader schema", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: WEATHER_READER_SCHEMA,
    });

    const records = [];
    for await (const record of parser.iterRecords()) {
      records.push(record);
    }
    assertWeatherStationTempRecords(records);
  });

  it("should iterate records with a reader schema as JSON string", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: JSON.stringify(WEATHER_READER_SCHEMA),
    });

    const records = [];
    for await (const record of parser.iterRecords()) {
      records.push(record);
    }
    assertWeatherStationTempRecords(records);
  });

  it("should iterate records with null reader schema", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: null,
    });

    const records = [];
    for await (const record of parser.iterRecords()) {
      records.push(record);
    }
    assertWeatherRecords(records);
  });

  it("should iterate records with reader schema as Type instance", async () => {
    const buffer = await loadWeatherAvroFile();
    const readerType = createType(WEATHER_READER_SCHEMA);
    const parser = new AvroFileParser(buffer, {
      readerSchema: readerType,
    });

    const records = [];
    for await (const record of parser.iterRecords()) {
      records.push(record);
    }
    assertWeatherStationTempRecords(records);
  });

  it("should use cached reader type and resolver on subsequent iterRecords calls", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: WEATHER_READER_SCHEMA,
    });

    // First iterRecords call creates and caches readerType and resolver
    const _iter1 = parser.iterRecords();

    // Second iterRecords call should use cached readerType and resolver
    const iter2 = parser.iterRecords();
    const records = [];
    for await (const record of iter2) {
      records.push(record);
    }
    assertWeatherStationTempRecords(records);
  });

  it("should use cached reader type when reader schema is a Type instance", async () => {
    const buffer = await loadWeatherAvroFile();
    const readerType = createType(WEATHER_READER_SCHEMA);
    const parser = new AvroFileParser(buffer, {
      readerSchema: readerType,
    });

    // First iterRecords call with Type instance
    const _iter1 = parser.iterRecords();

    // Second iterRecords call should use cached readerType
    const iter2 = parser.iterRecords();
    const records = [];
    for await (const record of iter2) {
      records.push(record);
    }
    assertWeatherStationTempRecords(records);
  });

  it("should throw error for incompatible reader schema", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: "string",
    });

    await assertRejects(
      async () => {
        for await (const _record of parser.iterRecords()) {
          // Should not reach here
        }
      },
      Error,
      "Schema evolution not supported",
    );
  });

  it("should throw error for bytes reader schema on record data", async () => {
    const buffer = await loadWeatherAvroFile();
    const parser = new AvroFileParser(buffer, {
      readerSchema: "bytes",
    });

    await assertRejects(
      async () => {
        for await (const _record of parser.iterRecords()) {
          // Should not reach here
        }
      },
      Error,
      "Schema evolution not supported",
    );
  });
});

it("should reject invalid magic bytes", async () => {
  const fileData = await loadWeatherAvroFile();
  // Modify magic bytes to invalid
  fileData[0] = 0;
  fileData[1] = 0;
  fileData[2] = 0;
  fileData[3] = 0;
  const parser = new AvroFileParser(fileData);

  await assertRejects(
    async () => {
      await parser.getHeader();
    },
    InvalidMagicError,
    "Invalid AVRO file: incorrect magic bytes",
  );
});

it("should reject missing avro.schema in meta", async () => {
  // Create a buffer with valid magic, empty meta, and dummy sync
  const magic = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]); // 'Obj\x01'
  const emptyMeta = new Uint8Array([0]); // varint 0 for empty map
  const dummySync = new Uint8Array(16); // dummy sync
  const headerData = new Uint8Array(
    magic.length + emptyMeta.length + dummySync.length,
  );
  headerData.set(magic, 0);
  headerData.set(emptyMeta, magic.length);
  headerData.set(dummySync, magic.length + emptyMeta.length);
  const parser = new AvroFileParser(headerData);

  await assertRejects(
    async () => {
      await parser.getHeader();
    },
    InvalidHeaderError,
    "AVRO schema not found in metadata",
  );
});

it("should cache header on multiple calls", async () => {
  const buffer = await loadWeatherAvroFile();
  const parser = new AvroFileParser(buffer);

  const header1 = await parser.getHeader();
  const header2 = await parser.getHeader();

  assertEquals(header1, header2); // Same object or equal
  assertWeatherHeader(header1);
});

/**
 * Load the weather-deflate.avro test file data.
 */
async function loadWeatherDeflateAvroFile(): Promise<Uint8Array> {
  return await Deno.readFile("test-data/weather-deflate.avro");
}

/**
 * Load the weather-zstd.avro test file data.
 */
async function loadWeatherZstdAvroFile(): Promise<Uint8Array> {
  return await Deno.readFile("test-data/weather-zstd.avro");
}

it("should parse header from weather-deflate.avro file", async () => {
  const buffer = await loadWeatherDeflateAvroFile();
  const parser = new AvroFileParser(buffer);

  const header = await parser.getHeader();
  assertEquals(typeof header, "object");
  assertEquals(header.magic.length, 4);
  assertEquals(header.sync.length, 16);
  const schemaJson = header.meta.get("avro.schema");
  assert(schemaJson);
  const schema = JSON.parse(new TextDecoder().decode(schemaJson));
  assertEquals(typeof schema, "object");
  const codec = header.meta.get("avro.codec");
  assertEquals(codec ? new TextDecoder().decode(codec) : undefined, "deflate");
});

it("should iterate records from weather-deflate.avro file", async () => {
  const buffer = await loadWeatherDeflateAvroFile();
  const parser = new AvroFileParser(buffer);

  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assert(records.length > 0, "Should have at least one record");
  // Check that records have the expected structure
  for (const record of records) {
    assert(typeof record === "object" && record !== null);
    assert("station" in record);
    assert("time" in record);
    assert("temp" in record);
  }
});

it("should reject unsupported zstd codec", async () => {
  const buffer = await loadWeatherZstdAvroFile();
  const parser = new AvroFileParser(buffer);

  await assertRejects(
    async () => {
      await parser.getHeader();
    },
    UnsupportedCodecError,
    "Unsupported codec: zstandard",
  );
});

it("should use custom decoders for zstandard codec", async () => {
  const buffer = await loadWeatherZstdAvroFile();
  const customDecoders = {
    "zstandard": { decode: (data: Uint8Array) => Promise.resolve(data) }, // Mock decoder
  };
  const parser = new AvroFileParser(buffer, { decoders: customDecoders });

  // getHeader should succeed because custom decoder is provided
  const header = await parser.getHeader();
  assertEquals(typeof header, "object");
  assertEquals(header.magic.length, 4);
  assertEquals(header.sync.length, 16);
  const schemaJson = header.meta.get("avro.schema");
  assert(schemaJson);
  const schema = JSON.parse(new TextDecoder().decode(schemaJson));
  assertEquals(typeof schema, "object");
  const codec = header.meta.get("avro.codec");
  assertEquals(
    codec ? new TextDecoder().decode(codec) : undefined,
    "zstandard",
  );
});

it("should throw error for truncated file in iterRecords", async () => {
  const fullData = await loadWeatherAvroFile();
  // Truncate the file after the header (use enough bytes for header but not full file)
  const truncatedData = fullData.slice(0, 300);
  const parser = new AvroFileParser(truncatedData);

  // Should be able to get header
  const header = await parser.getHeader();
  assertWeatherHeader(header);

  // iterRecords should throw an error for truncated files
  await assertRejects(
    async () => {
      for await (const _record of parser.iterRecords()) {
        // Should not reach here
      }
    },
    TruncatedFileError,
  );
});

it("should reject custom decoders that override built-in decoders", async () => {
  const buffer = await loadWeatherAvroFile();
  const customDecoders = {
    "null": { decode: () => Promise.resolve(new Uint8Array()) }, // Trying to override built-in
  };

  assertThrows(
    () => new AvroFileParser(buffer, { decoders: customDecoders }),
    Error,
    "Cannot override built-in decoder for codec: null",
  );
});

/**
 * Helper function to create a test buffer with boolean data.
 * @param includeEmptyCodec If true, sets avro.codec to empty Uint8Array; if false, omits avro.codec
 */
async function createTestBuffer(codec?: string): Promise<ArrayBuffer> {
  const arrayBuffer = new ArrayBuffer(1024);
  const writableBuffer = new InMemoryWritableBuffer(arrayBuffer);
  const writeTap = new WritableTap(writableBuffer);

  // Constants
  const magicBytes = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]); // 'Obj\x01'
  const syncBytes = new Uint8Array(16);
  syncBytes.fill(0x42); // Fill with pattern for easy identification

  // Create metadata with boolean schema
  const meta = new Map<string, Uint8Array>();
  meta.set("avro.schema", new TextEncoder().encode('"boolean"'));
  if (codec !== undefined) {
    meta.set("avro.codec", new TextEncoder().encode(codec));
  }

  // Write header using HEADER_TYPE
  const header = {
    magic: magicBytes,
    meta: meta,
    sync: syncBytes,
  };
  await HEADER_TYPE.write(writeTap, header);

  // Create boolean data (true = 1 byte)
  const booleanType = createType("boolean");
  const dataBuffer = new ArrayBuffer(1);
  const dataWriteTap = new WritableTap(dataBuffer);
  await booleanType.write(dataWriteTap, true);
  const booleanData = new Uint8Array(dataBuffer);

  // Write block using BLOCK_TYPE
  const block = {
    count: 1n, // 1 record
    data: booleanData,
    sync: syncBytes,
  };
  await BLOCK_TYPE.write(writeTap, block);

  return arrayBuffer.slice(0, writeTap.getPos());
}

/**
 * Helper function to create a test buffer with zero records.
 */
async function createTestBufferZeroRecords(): Promise<ArrayBuffer> {
  const arrayBuffer = new ArrayBuffer(1024);
  const writableBuffer = new InMemoryWritableBuffer(arrayBuffer);
  const writeTap = new WritableTap(writableBuffer);

  // Constants
  const magicBytes = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]); // 'Obj\x01'
  const syncBytes = new Uint8Array(16);
  syncBytes.fill(0x42); // Fill with pattern for easy identification

  // Create metadata with boolean schema
  const meta = new Map<string, Uint8Array>();
  meta.set("avro.schema", new TextEncoder().encode('"boolean"'));

  // Write header using HEADER_TYPE
  const header = {
    magic: magicBytes,
    meta: meta,
    sync: syncBytes,
  };
  await HEADER_TYPE.write(writeTap, header);

  // Write block with zero records
  const block = {
    count: 0n, // 0 records
    data: new Uint8Array(0),
    sync: syncBytes,
  };
  await BLOCK_TYPE.write(writeTap, block);

  return arrayBuffer.slice(0, writeTap.getPos());
}

/**
 * Helper function to create a test buffer with multiple blocks.
 */
async function createTestBufferMultiBlock(): Promise<ArrayBuffer> {
  const arrayBuffer = new ArrayBuffer(2048);
  const writableBuffer = new InMemoryWritableBuffer(arrayBuffer);
  const writeTap = new WritableTap(writableBuffer);

  // Constants
  const magicBytes = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]); // 'Obj\x01'
  const syncBytes = new Uint8Array(16);
  syncBytes.fill(0x42); // Fill with pattern for easy identification

  // Create metadata with boolean schema
  const meta = new Map<string, Uint8Array>();
  meta.set("avro.schema", new TextEncoder().encode('"boolean"'));

  // Write header using HEADER_TYPE
  const header = {
    magic: magicBytes,
    meta: meta,
    sync: syncBytes,
  };
  await HEADER_TYPE.write(writeTap, header);

  // Create boolean data (true = 1 byte)
  const booleanType = createType("boolean");

  // First block: 1 record
  const dataBuffer1 = new ArrayBuffer(1);
  const dataWriteTap1 = new WritableTap(dataBuffer1);
  await booleanType.write(dataWriteTap1, true);
  const booleanData1 = new Uint8Array(dataBuffer1);

  const block1 = {
    count: 1n,
    data: booleanData1,
    sync: syncBytes,
  };
  await BLOCK_TYPE.write(writeTap, block1);

  // Second block: 1 record (false)
  const dataBuffer2 = new ArrayBuffer(1);
  const dataWriteTap2 = new WritableTap(dataBuffer2);
  await booleanType.write(dataWriteTap2, false);
  const booleanData2 = new Uint8Array(dataBuffer2);

  const block2 = {
    count: 1n,
    data: booleanData2,
    sync: syncBytes,
  };
  await BLOCK_TYPE.write(writeTap, block2);

  return arrayBuffer.slice(0, writeTap.getPos());
}

it("should handle empty avro.codec in meta", async () => {
  const buffer = await createTestBuffer("");
  const parser = new AvroFileParser(buffer);

  // Verify header
  const parsedHeader = await parser.getHeader();
  assertEquals(parsedHeader.magic.length, 4);
  assertEquals(parsedHeader.sync.length, 16);
  const codec = parsedHeader.meta.get("avro.codec");
  assertEquals(new TextDecoder().decode(codec), "");

  // Verify records
  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assertEquals(records.length, 1);
  assertEquals(records[0], true);
});

it("should handle null avro.codec in meta", async () => {
  const buffer = await createTestBuffer("null");
  const parser = new AvroFileParser(buffer);

  // Verify header
  const parsedHeader = await parser.getHeader();
  assertEquals(
    new TextDecoder().decode(parsedHeader.meta.get("avro.codec")),
    "null",
  );
  assertEquals(parsedHeader.magic.length, 4);
  assertEquals(parsedHeader.sync.length, 16);

  // Verify records
  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assertEquals(records.length, 1);
  assertEquals(records[0], true);
});

it("should handle missing avro.codec in meta", async () => {
  const buffer = await createTestBuffer();
  const parser = new AvroFileParser(buffer);

  // Verify header
  const parsedHeader = await parser.getHeader();
  const codecJson = parsedHeader.meta.get("avro.codec");
  assertEquals(codecJson, undefined);

  // Verify records
  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assertEquals(records.length, 1);
  assertEquals(records[0], true);
});

it("should throw error for garbage data appended to valid buffer", async () => {
  const buffer = await createTestBuffer();
  const originalData = new Uint8Array(buffer);

  // Append fixed garbage string
  const garbage = new TextEncoder().encode("this is some random garbage");
  const extendedLength = originalData.length + garbage.length;
  const extendedArray = new Uint8Array(extendedLength);
  extendedArray.set(originalData, 0);
  extendedArray.set(garbage, originalData.length);

  const parser = new AvroFileParser(extendedArray);

  // Should be able to get header
  const header = await parser.getHeader();
  assertEquals(header.magic.length, 4);

  // iterRecords should throw an error due to garbage data
  await assertRejects(
    async () => {
      for await (const _record of parser.iterRecords()) {
        // Should not reach here
      }
    },
    Error,
  );
});

it("should throw error when reading boolean data as string", async () => {
  const buffer = await createTestBuffer();
  const parser = new AvroFileParser(buffer, { readerSchema: "string" });

  await assertRejects(
    async () => {
      for await (const _record of parser.iterRecords()) {
        // Should not reach here
      }
    },
    Error,
    "Schema evolution not supported",
  );
});

it("should handle file with zero records", async () => {
  const buffer = await createTestBufferZeroRecords();
  const parser = new AvroFileParser(buffer);

  // Verify header
  const header = await parser.getHeader();
  assertEquals(header.magic.length, 4);
  assertEquals(header.sync.length, 16);

  // Verify no records
  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assertEquals(records.length, 0);
});

it("should throw error for invalid JSON in avro.schema", async () => {
  // Create a buffer with invalid JSON in schema
  const arrayBuffer = new ArrayBuffer(1024);
  const writableBuffer = new InMemoryWritableBuffer(arrayBuffer);
  const writeTap = new WritableTap(writableBuffer);

  const magicBytes = new Uint8Array([0x4F, 0x62, 0x6A, 0x01]);
  const syncBytes = new Uint8Array(16);
  syncBytes.fill(0x42);

  const meta = new Map<string, Uint8Array>();
  meta.set("avro.schema", new TextEncoder().encode('{"invalid": json')); // Invalid JSON

  const header = {
    magic: magicBytes,
    meta: meta,
    sync: syncBytes,
  };
  await HEADER_TYPE.write(writeTap, header);

  const bytes = arrayBuffer.slice(0, writeTap.getPos() + 1);
  const parser = new AvroFileParser(bytes);

  await assertRejects(
    async () => {
      await parser.getHeader();
    },
    InvalidHeaderError,
    "avro.schema is not valid JSON",
  );
});

it("should handle file with multiple data blocks", async () => {
  const buffer = await createTestBufferMultiBlock();
  const parser = new AvroFileParser(buffer);

  // Verify header
  const header = await parser.getHeader();
  assertEquals(header.magic.length, 4);
  assertEquals(header.sync.length, 16);

  // Verify records: true, false
  const records = [];
  for await (const record of parser.iterRecords()) {
    records.push(record);
  }
  assertEquals(records.length, 2);
  assertEquals(records[0], true);
  assertEquals(records[1], false);
});

it("should throw error for invalid reader schema type", async () => {
  const buffer = await createTestBuffer();
  const parser = new AvroFileParser(buffer, { readerSchema: 123 }); // Invalid type

  await assertRejects(
    async () => {
      for await (const _record of parser.iterRecords()) {
        // Should not reach here
      }
    },
    Error,
  );
});

it("should cache header on concurrent calls", async () => {
  const buffer = await createTestBuffer();
  const parser = new AvroFileParser(buffer);

  // Call getHeader concurrently
  const [header1, header2, header3] = await Promise.all([
    parser.getHeader(),
    parser.getHeader(),
    parser.getHeader(),
  ]);

  // All should be the same object
  assertEquals(header1, header2);
  assertEquals(header2, header3);
  // Verify basic structure
  assertEquals(typeof header1, "object");
  assertEquals(header1.magic.length, 4);
  assertEquals(header1.sync.length, 16);
});

it("should reject a block whose sync marker does not match the header", async () => {
  const fileData = (await loadWeatherAvroFile()).slice();
  fileData[fileData.length - 1] ^= 0xff;
  const parser = new AvroFileParser(fileData);

  await assertRejects(
    async () => {
      for await (const _record of parser.iterRecords()) {
        // Records before the corrupted marker may be yielded.
      }
    },
    SyncMismatchError,
    "sync marker mismatch",
  );
});

it("should match the sync parser across multiple blocks with a resolver", async () => {
  const writerSchema = {
    type: "record",
    name: "Item",
    fields: [
      { name: "id", type: "int" },
      { name: "name", type: "string" },
      { name: "tags", type: { type: "array", items: "string" } },
    ],
  };
  const readerSchema = {
    type: "record",
    name: "Item",
    fields: [
      { name: "id", type: "long" },
      { name: "name", type: "string" },
      { name: "score", type: "double", default: 0.5 },
    ],
  };

  const out = new SyncInMemoryWritableBuffer(new ArrayBuffer(64 * 1024));
  const writer = new SyncAvroFileWriter(out, {
    schema: writerSchema,
    blockSize: 256,
  });
  for (let i = 0; i < 200; i++) {
    writer.append({ id: i, name: `item-${i}`, tags: ["a", `t${i}`] });
  }
  writer.close();
  const bytes = out.getBufferCopy();

  const asyncRecords: unknown[] = [];
  const asyncParser = new AvroFileParser(bytes, {
    readerSchema,
  });
  for await (const record of asyncParser.iterRecords()) {
    asyncRecords.push(record);
  }

  const syncParser = new SyncAvroFileParser(bytes, { readerSchema });
  const syncRecords = [...syncParser.iterRecords()];

  assertEquals(asyncRecords.length, 200);
  assertEquals(asyncRecords, syncRecords);
  assertEquals(asyncRecords[199], { id: 199n, name: "item-199", score: 0.5 });
});

describe("AvroFileParser ignoreNamespaces", () => {
  const NS_READER_SCHEMA = {
    type: "record",
    name: "elsewhere.Weather",
    fields: [{ name: "station", type: "string" }],
  } as const;

  async function readAll(parser: AvroFileParser): Promise<unknown[]> {
    const records = [];
    for await (const record of parser.iterRecords()) records.push(record);
    return records;
  }

  it("refuses a reader schema in another namespace by default", async () => {
    const bytes = await Deno.readFile("test-data/weather.avro");
    await assertRejects(
      () =>
        readAll(new AvroFileParser(bytes, { readerSchema: NS_READER_SCHEMA })),
    );
    await assertRejects(() =>
      readAll(
        new AvroFileParser(bytes, {
          readerSchema: NS_READER_SCHEMA,
          ignoreNamespaces: false,
        }),
      )
    );
  });

  it("matches the unqualified name when asked", async () => {
    const bytes = await Deno.readFile("test-data/weather.avro");
    const records = await readAll(
      new AvroFileParser(bytes, {
        readerSchema: NS_READER_SCHEMA,
        ignoreNamespaces: true,
      }),
    );
    assertEquals(records[0], { station: "011990-99999" });
  });
});

describe("AvroFileParser preferSameType", () => {
  const readerSchema = {
    type: "record",
    name: "test.Weather",
    fields: [{ name: "temp", type: ["float", "int"] }],
  };

  it("is off by default, and uses the writer's own type when on", async () => {
    const bytes = await Deno.readFile("test-data/weather.avro");
    for (
      const [options, expected] of [
        [{}, { float: 0 }],
        [{ preferSameType: false }, { float: 0 }],
        [{ preferSameType: true }, { int: 0 }],
      ] as const
    ) {
      const records = await Array.fromAsync(
        new AvroFileParser(bytes, { readerSchema, ...options }).iterRecords(),
      );
      assertEquals(records[0], { temp: expected });
    }
  });
});
