import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  SyncAvroReader,
  type SyncAvroReaderInstance,
} from "../avro_reader_sync.ts";
import { SyncBytesChunkSource } from "../serialization/streams/bytes_chunk_source_sync.ts";
import { SyncChunkSource } from "../serialization/streams/chunk_source_sync.ts";

const EXPECTED_WEATHER_RECORDS = [
  { station: "011990-99999", time: -619524000000n, temp: 0 },
  { station: "011990-99999", time: -619506000000n, temp: 22 },
  { station: "011990-99999", time: -619484400000n, temp: -11 },
  { station: "012650-99999", time: -655531200000n, temp: 111 },
  { station: "012650-99999", time: -655509600000n, temp: 78 },
] as const;

const WEATHER_READER_SCHEMA = {
  type: "record",
  name: "test.Weather",
  fields: [
    { name: "station", type: "string" },
    { name: "temp", type: "int" },
  ],
} as const;

const TEXT_DECODER = new TextDecoder();

async function loadWeatherBuffer(): Promise<Uint8Array> {
  return await Deno.readFile("test-data/weather.avro");
}

function readAll(reader: SyncAvroReaderInstance): unknown[] {
  return Array.from(reader.iterRecords());
}

function assertWeatherRecords(records: unknown[]): void {
  assertEquals(records.length, EXPECTED_WEATHER_RECORDS.length);
  for (let i = 0; i < records.length; i++) {
    const actual = records[i] as Record<string, unknown>;
    const expected = EXPECTED_WEATHER_RECORDS[i];
    assertEquals(actual.station, expected.station);
    assertEquals(actual.time, expected.time);
    assertEquals(actual.temp, expected.temp);
  }
}

function assertStationTempRecords(records: unknown[]): void {
  assertEquals(records.length, EXPECTED_WEATHER_RECORDS.length);
  for (let i = 0; i < records.length; i++) {
    const record = records[i] as Record<string, unknown>;
    assertEquals(Object.keys(record).sort(), ["station", "temp"]);
    assertEquals(record.station, EXPECTED_WEATHER_RECORDS[i].station);
    assertEquals(record.temp, EXPECTED_WEATHER_RECORDS[i].temp);
  }
}

class FsSyncStreamReader extends SyncChunkSource {
  #file: Deno.FsFile;
  #chunkSize: number;
  #closed = false;

  constructor(path: string, chunkSize = 512) {
    super();
    this.#file = Deno.openSync(path, { read: true });
    this.#chunkSize = chunkSize;
  }

  readNext(): Uint8Array | undefined {
    if (this.#closed) {
      return undefined;
    }
    const buffer = new Uint8Array(this.#chunkSize);
    const bytesRead = this.#file.readSync(buffer);
    if (bytesRead === null || bytesRead === 0) {
      this.close();
      return undefined;
    }
    return buffer.slice(0, bytesRead);
  }

  close(): void {
    if (!this.#closed) {
      this.#closed = true;
      this.#file.close();
    }
  }

  isClosed(): boolean {
    return this.#closed;
  }
}

class TrackingStreamReader extends SyncBytesChunkSource {
  #closed = false;

  constructor(source: Uint8Array, chunkSize: number) {
    super(source, chunkSize);
  }

  override close(): void {
    this.#closed = true;
    super.close();
  }

  public closed(): boolean {
    return this.#closed;
  }
}

describe("SyncAvroReader", () => {
  it("reads weather.avro via sync buffer", async () => {
    const buffer = await loadWeatherBuffer();
    const reader = SyncAvroReader.fromBuffer(buffer);

    const header = reader.getHeader();
    const schemaJson = header.meta.get("avro.schema");
    assertEquals(Boolean(schemaJson), true);
    const schema = JSON.parse(TEXT_DECODER.decode(schemaJson!));
    assertEquals(schema.name, "Weather");
    assertEquals(schema.namespace, "test");

    const records = readAll(reader);
    assertWeatherRecords(records);
  });

  it("applies reader schema when provided", async () => {
    const buffer = await loadWeatherBuffer();
    const reader = SyncAvroReader.fromBuffer(buffer, {
      readerSchema: WEATHER_READER_SCHEMA,
    });

    const records = readAll(reader);
    assertStationTempRecords(records);
  });

  it("reads using fixed-size sync stream adapter", async () => {
    const fileBytes = await Deno.readFile("test-data/weather.avro");
    const stream = new SyncBytesChunkSource(fileBytes, 256);
    const reader = SyncAvroReader.fromStream(stream);
    const records = readAll(reader);
    assertWeatherRecords(records);
  });

  it("refuses a stream that is locked by another reader", async () => {
    const stream = new SyncBytesChunkSource(
      await loadWeatherBuffer(),
      256,
    );
    const reader = SyncAvroReader.fromStream(stream);

    assertThrows(
      () => SyncAvroReader.fromStream(stream),
      Error,
      "This source is locked by another reader",
    );

    assertWeatherRecords(readAll(reader));
  });

  it("unlocks the stream before the close hook, even if closing it fails", async () => {
    const bytes = await loadWeatherBuffer();
    let at = 0;
    let failClose = false;
    const stream: SyncChunkSource = new class extends SyncChunkSource {
      readNext() {
        const chunk = bytes.subarray(at, at + 256);
        at += chunk.length;
        return chunk.length === 0 ? undefined : chunk;
      }

      close() {
        // Back to the start, so the stream can be read again.
        at = 0;
        if (failClose) {
          throw new Error("close failure");
        }
      }
    }();
    let second: SyncAvroReaderInstance | undefined;
    const first = SyncAvroReader.fromStream(stream, {
      closeHook: () => {
        second = SyncAvroReader.fromStream(stream);
      },
    });
    first.iterRecords().next();

    first.close();

    assertThrows(
      () => first.iterRecords().next(),
      Error,
      "This reader was closed",
    );
    assertWeatherRecords(readAll(second!));
    second!.close();

    failClose = true;
    let third: SyncAvroReaderInstance | undefined;
    const failing = SyncAvroReader.fromStream(stream, {
      closeHook: () => {
        third = SyncAvroReader.fromStream(stream);
      },
    });
    failing.close();
    assertWeatherRecords(readAll(third!));
  });

  it("runs the close hook even if the stream's own unlock fails", async () => {
    class BadUnlock extends SyncBytesChunkSource {
      override lock(): () => void {
        return () => {
          throw new Error("unlock failure");
        };
      }
    }
    let hooks = 0;
    const stream = new BadUnlock(await loadWeatherBuffer(), 256);
    const reader = SyncAvroReader.fromStream(stream, {
      closeHook: () => {
        hooks++;
      },
    });

    reader.close();
    reader.close();

    assertEquals(hooks, 1);
  });

  it("closes the underlying stream and user hook exactly once", async () => {
    const fileBytes = await Deno.readFile("test-data/weather.avro");
    const trackingStream = new TrackingStreamReader(fileBytes, 128);
    let closeHookCalls = 0;
    const reader = SyncAvroReader.fromStream(trackingStream, {
      readerSchema: WEATHER_READER_SCHEMA,
      closeHook: () => {
        closeHookCalls++;
        if (closeHookCalls === 1) {
          throw new Error("close hook failure");
        }
      },
    });

    const records = readAll(reader);
    assertStationTempRecords(records);

    reader.close();
    reader.close();
    assertEquals(closeHookCalls, 1);
    assertEquals(trackingStream.closed(), true);
  });

  it("supports FsSyncStreamReader for Deno files", () => {
    const stream = new FsSyncStreamReader("test-data/weather.avro", 320);
    const reader = SyncAvroReader.fromStream(stream);
    const records = readAll(reader);
    assertWeatherRecords(records);

    reader.close();
    assertEquals(stream.isClosed(), true);
  });

  it("ignores close hook errors for buffer readers", async () => {
    const buffer = await loadWeatherBuffer();
    let callCount = 0;
    const reader = SyncAvroReader.fromBuffer(buffer, {
      closeHook: () => {
        callCount++;
        throw new Error("boom");
      },
    });

    reader.close();
    reader.close();
    assertEquals(callCount, 1);
  });
});

describe("SyncAvroReader ignoreNamespaces", () => {
  const readerSchema = {
    type: "record",
    name: "elsewhere.Weather",
    fields: [{ name: "station", type: "string" }],
  } as const;

  it("refuses a reader schema in another namespace by default", () => {
    const bytes = Deno.readFileSync("test-data/weather.avro");
    assertThrows(() =>
      readAll(SyncAvroReader.fromBuffer(bytes, { readerSchema }))
    );
    assertThrows(() =>
      readAll(
        SyncAvroReader.fromBuffer(bytes, {
          readerSchema,
          ignoreNamespaces: false,
        }),
      )
    );
  });

  it("matches the unqualified name for buffers and streams", () => {
    const bytes = Deno.readFileSync("test-data/weather.avro");
    const options = { readerSchema, ignoreNamespaces: true };
    for (
      const reader of [
        SyncAvroReader.fromBuffer(bytes, options),
        SyncAvroReader.fromStream(
          new SyncBytesChunkSource(bytes, 256),
          options,
        ),
      ]
    ) {
      assertEquals(readAll(reader)[0], { station: "011990-99999" });
    }
  });
});

describe("SyncAvroReader preferSameType", () => {
  const readerSchema = {
    type: "record",
    name: "test.Weather",
    fields: [{ name: "temp", type: ["float", "int"] }],
  };

  it("is off by default, and uses the writer's own type when on", () => {
    const bytes = Deno.readFileSync("test-data/weather.avro");
    for (
      const [options, expected] of [
        [{}, { float: 0 }],
        [{ preferSameType: false }, { float: 0 }],
        [{ preferSameType: true }, { int: 0 }],
      ] as const
    ) {
      const records = readAll(
        SyncAvroReader.fromBuffer(bytes, { readerSchema, ...options }),
      );
      assertEquals(records[0], { temp: expected });
    }
  });
});
