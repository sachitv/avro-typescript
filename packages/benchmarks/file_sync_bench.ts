import {
  type ISyncChunkSink,
  SyncAvroReader,
  SyncAvroWriter,
  SyncChunkSource,
} from "../../src/mod.ts";
import type { SchemaLike } from "../../src/type/create_type.ts";
import avsc from "npm:avsc@5.7.9";
import avrojs from "npm:avro-js@1.12.1";
import { once } from "node:events";
import { createWriteStream } from "node:fs";
import type { Duplex, Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import type { BenchmarkLibrary } from "./library_targets.ts";
type AvscEncoderSchema = Parameters<typeof avsc.createFileEncoder>[1];

const BENCH_SCHEMA: SchemaLike = {
  type: "record",
  name: "BenchRecord",
  fields: [
    { name: "id", type: "long" },
    { name: "label", type: "string" },
    { name: "value", type: "double" },
    { name: "active", type: "boolean" },
  ],
};

type BenchRecord = {
  id: bigint;
  label: string;
  value: number;
  active: boolean;
};

type BenchRecordLike = {
  value: number;
};

function generateRecords(count: number): BenchRecord[] {
  return Array.from({ length: count }, (_, index) => ({
    id: BigInt(index),
    label: `record-${index}`,
    value: index * Math.PI,
    active: index % 2 === 0,
  }));
}

const RECORD_COUNTS = [1000, 10000, 100000];
const SAMPLE_FILES = new Map<BenchmarkLibrary, Map<number, string>>();

class FsSyncStreamReader extends SyncChunkSource {
  #file: Deno.FsFile;
  #chunkSize: number;
  #closed = false;

  constructor(path: string, chunkSize = 4096) {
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
}

class FsSyncStreamWriter implements ISyncChunkSink {
  #file: Deno.FsFile;
  #closed = false;

  constructor(path: string) {
    this.#file = Deno.openSync(path, {
      write: true,
      create: true,
      truncate: true,
    });
  }

  writeBytes(data: Uint8Array): void {
    if (this.#closed || data.length === 0) {
      return;
    }
    this.#file.writeSync(data);
  }

  writeBytesFrom(data: Uint8Array, offset: number, length: number): void {
    if (this.#closed || length === 0) {
      return;
    }
    this.#file.writeSync(data.subarray(offset, offset + length));
  }

  close(): void {
    if (!this.#closed) {
      this.#closed = true;
      this.#file.close();
    }
  }
}

const TEMP_DIR = Deno.makeTempDirSync({ prefix: "sync-avro-bench-" });

interface SyncFileTarget {
  id: BenchmarkLibrary;
  label: string;
  writeRecords(path: string, records: BenchRecord[]): Promise<void>;
  iterateRecords(
    path: string,
    onRecord: (record: BenchRecordLike) => void,
  ): Promise<void>;
}

const syncFileTargets: SyncFileTarget[] = [
  {
    id: "avro-typescript",
    label: "avro-typescript",
    // deno-lint-ignore require-await
    writeRecords: async (path, records) => {
      const writer = SyncAvroWriter.toStream(new FsSyncStreamWriter(path), {
        schema: BENCH_SCHEMA,
      });
      try {
        for (const record of records) {
          writer.append(record);
        }
      } finally {
        writer.close();
      }
    },
    // deno-lint-ignore require-await
    iterateRecords: async (path, onRecord) => {
      const reader = SyncAvroReader.fromStream(new FsSyncStreamReader(path));
      try {
        for (const record of reader.iterRecords()) {
          onRecord(record as BenchRecordLike);
        }
      } finally {
        reader.close();
      }
    },
  },
  {
    id: "avsc",
    label: "avsc",
    writeRecords: (path, records) =>
      writeWithNodeEncoder(
        new avsc.streams.BlockEncoder(BENCH_SCHEMA as AvscEncoderSchema),
        path,
        records,
      ),
    iterateRecords: (path, onRecord) =>
      iterateNodeDecoder(avsc.createFileDecoder(path), onRecord),
  },
  {
    id: "avro-js",
    label: "avro-js",
    writeRecords: (path, records) =>
      writeWithNodeEncoder(
        new avrojs.streams.BlockEncoder(BENCH_SCHEMA),
        path,
        records,
      ),
    iterateRecords: (path, onRecord) =>
      iterateNodeDecoder(avrojs.createFileDecoder(path), onRecord),
  },
];

await prepareSampleFiles();

globalThis.addEventListener("unload", () => {
  try {
    Deno.removeSync(TEMP_DIR, { recursive: true });
  } catch {
    // ignore teardown failures
  }
});

for (const target of syncFileTargets) {
  for (const count of RECORD_COUNTS) {
    Deno.bench(
      `sync avro writer (file, ${count} records) [${target.label}]`,
      async () => {
        const records = generateRecords(count);
        const filePath = Deno.makeTempFileSync({
          dir: TEMP_DIR,
          prefix: `sync-${target.id}-writer-`,
        });
        try {
          await target.writeRecords(filePath, records);
        } finally {
          Deno.removeSync(filePath);
        }
      },
    );
  }
}

for (const target of syncFileTargets) {
  for (const count of RECORD_COUNTS) {
    const sampleFile = SAMPLE_FILES.get(target.id)?.get(count);
    if (!sampleFile) {
      continue;
    }
    Deno.bench(
      `sync avro reader (file, ${count} records) [${target.label}]`,
      async () => {
        let readCount = 0;
        await target.iterateRecords(sampleFile, () => {
          readCount++;
        });
        if (readCount !== count) {
          throw new Error(
            `${target.label} reader failed to read all ${count} records`,
          );
        }
      },
    );
  }
}

for (const target of syncFileTargets) {
  for (const count of RECORD_COUNTS) {
    // Exact, as doubles are not rounded and are added up in the same order.
    const expectedSum = generateRecords(count)
      .reduce((sum, { value }) => sum + value, 0);
    Deno.bench(
      `sync avro round trip (file, ${count} records) [${target.label}]`,
      async () => {
        const records = generateRecords(count);
        const filePath = Deno.makeTempFileSync({
          dir: TEMP_DIR,
          prefix: `sync-${target.id}-roundtrip-`,
        });
        try {
          await target.writeRecords(filePath, records);
          let sum = 0;
          let readCount = 0;
          await target.iterateRecords(filePath, (record) => {
            sum += Number((record as { value?: number }).value ?? 0);
            readCount++;
          });
          if (readCount !== count || sum !== expectedSum) {
            throw new Error(
              `${target.label} read ${readCount} of ${count} records back, ` +
                `with a sum of ${sum} and not ${expectedSum}`,
            );
          }
        } finally {
          Deno.removeSync(filePath);
        }
      },
    );
  }
}

async function prepareSampleFiles(): Promise<void> {
  for (const target of syncFileTargets) {
    const filesForTarget = new Map<number, string>();
    SAMPLE_FILES.set(target.id, filesForTarget);
    for (const count of RECORD_COUNTS) {
      const records = generateRecords(count);
      const filePath = Deno.makeTempFileSync({
        dir: TEMP_DIR,
        prefix: `sync-${target.id}-sample-${count}-`,
      });
      await target.writeRecords(filePath, records);
      filesForTarget.set(count, filePath);
    }
  }
}

/**
 * Does what `createFileEncoder` does, which gives no access to the file. Its
 * encoder is finished before the file is written, so reading the file then can
 * find only part of it, or nothing.
 */
async function writeWithNodeEncoder(
  encoder: Duplex,
  path: string,
  records: BenchRecord[],
): Promise<void> {
  const write = async () => {
    for (const record of records) {
      if (!encoder.write(formatRecordForNode(record))) {
        await once(encoder, "drain");
      }
    }
    encoder.end();
  };
  await Promise.all([
    pipeline(encoder, createWriteStream(path)),
    write().catch((error) => {
      encoder.destroy(error);
      throw error;
    }),
  ]);
}

async function iterateNodeDecoder(
  decoder: Readable & AsyncIterable<unknown>,
  onRecord: (record: BenchRecordLike) => void,
): Promise<void> {
  try {
    for await (const record of decoder as AsyncIterable<BenchRecordLike>) {
      onRecord(record);
    }
  } finally {
    decoder.destroy();
  }
}

function formatRecordForNode(record: BenchRecord) {
  return {
    id: Number(record.id),
    label: record.label,
    value: record.value,
    active: record.active,
  };
}
