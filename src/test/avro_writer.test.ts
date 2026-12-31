import { assert, assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  AvroWriter,
  type AvroWriterInstance,
  type AvroWriterOptions,
} from "../avro_writer.ts";
import { AvroReader } from "../avro_reader.ts";
import {
  InMemoryWritableBuffer,
} from "../serialization/buffers/in_memory_buffer.ts";
import { concatUint8Arrays } from "../internal/collections/array_utils.ts";
import { BLOCK_TYPE } from "../serialization/avro_constants.ts";
import { WritableTap } from "../serialization/tap.ts";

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

async function readAllRecords(
  buffer: ArrayBuffer | ArrayBufferLike,
): Promise<unknown[]> {
  const reader = AvroReader.fromBuffer(buffer as ArrayBuffer);
  const records: unknown[] = [];
  for await (const record of reader.iterRecords()) {
    records.push(record);
  }
  return records;
}

describe("AvroWriter", () => {
  it("writes records to a writable buffer", async () => {
    const arrayBuffer = new ArrayBuffer(1024);
    const buffer = new InMemoryWritableBuffer(arrayBuffer);
    const writer = AvroWriter.toBuffer(buffer, { schema: SIMPLE_SCHEMA });
    for (const record of SAMPLE_RECORDS) {
      await writer.append(record);
    }
    await writer.close();

    const bufferData = buffer.getBufferCopy();
    const records = await readAllRecords(bufferData);
    assertEquals(records, SAMPLE_RECORDS);
  });

  it("writes to a WritableStream and closes it", async () => {
    const chunks: Uint8Array[] = [];
    let closed = false;
    const stream = new WritableStream<Uint8Array>({
      write(chunk) {
        chunks.push(chunk.slice());
      },
      close() {
        closed = true;
      },
    });

    const writer = AvroWriter.toStream(stream, { schema: SIMPLE_SCHEMA });
    for (const record of SAMPLE_RECORDS) {
      await writer.append(record);
    }
    await writer.close();

    assert(closed);
    const totalBytes = concatChunks(chunks);
    const records = await readAllRecords(totalBytes.buffer);
    assertEquals(records, SAMPLE_RECORDS);
  });

  it("closes a WritableStream once when calls overlap", async () => {
    const chunks: Uint8Array[] = [];
    let closes = 0;
    let isClosed = false;
    const stream = new WritableStream<Uint8Array>({
      write(chunk) {
        chunks.push(chunk.slice());
      },
      async close() {
        closes++;
        await new Promise((resolve) => setTimeout(resolve, 5));
        isClosed = true;
      },
    });
    const writer = AvroWriter.toStream(stream, {
      schema: SIMPLE_SCHEMA,
      blockSize: 1,
    });
    await Promise.all([
      ...SAMPLE_RECORDS.map((record) => writer.append(record)),
      writer.close(),
      // Must not be done before the stream is.
      writer.close().then(() => assert(isClosed)),
    ]);
    assertEquals(closes, 1);
    assertEquals(stream.locked, false);
    assertEquals(
      await readAllRecords(concatChunks(chunks).buffer),
      SAMPLE_RECORDS,
    );
  });

  for (const last of ["flushBlock", "close"] as const) {
    it(`can be closed inside onBlock during ${last}()`, async () => {
      const chunks: Uint8Array[] = [];
      const closings: Promise<void>[] = [];
      const stream = new WritableStream<Uint8Array>({
        write(chunk) {
          chunks.push(chunk);
        },
      });
      const writer: AvroWriterInstance = AvroWriter.toStream(stream, {
        schema: SIMPLE_SCHEMA,
        onBlock: () => {
          closings.push(writer.close());
        },
      });
      await writer.append(SAMPLE_RECORDS[0]);
      await writer[last]();
      await Promise.all(closings);

      assertEquals(closings.length, 1);
      assertEquals(stream.locked, false);
      assertEquals(
        await readAllRecords(concatUint8Arrays(chunks).slice().buffer),
        [SAMPLE_RECORDS[0]],
      );
    });
  }

  it("leaves the WritableStream unlocked when the options are refused", () => {
    const stream = new WritableStream<Uint8Array>();

    assertThrows(
      () =>
        AvroWriter.toStream(stream, {
          schema: SIMPLE_SCHEMA,
          metadata: { "avro.custom": new Uint8Array() },
        }),
      Error,
      "is reserved",
    );

    assertEquals(stream.locked, false);
  });

  describe("when a WritableStream cannot be completed", () => {
    const encoderError = new Error("encoder failed");
    const failingEncoder: AvroWriterOptions = {
      schema: SIMPLE_SCHEMA,
      codec: "failing",
      encoders: { failing: { encode: () => Promise.reject(encoderError) } },
    };

    it("aborts and unlocks the stream when writing fails", async () => {
      const abortReasons: unknown[] = [];
      const stream = new WritableStream<Uint8Array>({
        abort(reason) {
          abortReasons.push(reason);
        },
      });
      const writer = AvroWriter.toStream(stream, failingEncoder);
      await writer.append(SAMPLE_RECORDS[0]);

      const error = await assertRejects(() => writer.close());

      assertEquals(error, encoderError);
      assertEquals(abortReasons, [encoderError]);
      assertEquals(stream.locked, false);
    });

    it("reports the write error when aborting fails too", async () => {
      const stream = new WritableStream<Uint8Array>({
        abort() {
          throw new Error("abort failed");
        },
      });
      const writer = AvroWriter.toStream(stream, failingEncoder);
      await writer.append(SAMPLE_RECORDS[0]);

      const error = await assertRejects(() => writer.close());

      assertEquals(error, encoderError);
      assertEquals(stream.locked, false);
    });

    it("does not wait for an abort that never finishes", async () => {
      const stream = new WritableStream<Uint8Array>({
        abort: () => new Promise(() => {}),
      });
      const writer = AvroWriter.toStream(stream, failingEncoder);
      await writer.append(SAMPLE_RECORDS[0]);

      const error = await assertRejects(() => writer.close());

      assertEquals(error, encoderError);
      assertEquals(stream.locked, false);
    });

    it("unlocks the stream when closing it fails", async () => {
      const closeError = new Error("stream failed to close");
      const stream = new WritableStream<Uint8Array>({
        close() {
          throw closeError;
        },
      });
      const writer = AvroWriter.toStream(stream, { schema: SIMPLE_SCHEMA });
      await writer.append(SAMPLE_RECORDS[0]);

      const error = await assertRejects(() => writer.close());

      assertEquals(error, closeError);
      assertEquals(stream.locked, false);
    });
  });

  it("supports manual flushBlock calls", async () => {
    const arrayBuffer = new ArrayBuffer(1024);
    const buffer = new InMemoryWritableBuffer(arrayBuffer);
    const writer = AvroWriter.toBuffer(buffer, {
      schema: SIMPLE_SCHEMA,
      blockSize: 1,
    });

    // Append records and manually flush
    await writer.append(SAMPLE_RECORDS[0]);
    await writer.flushBlock();
    await writer.append(SAMPLE_RECORDS[1]);
    await writer.flushBlock();
    await writer.append(SAMPLE_RECORDS[2]);
    await writer.close();

    const bufferData = buffer.getBufferCopy();
    const records = await readAllRecords(bufferData);
    assertEquals(records, SAMPLE_RECORDS);
  });

  it("handles double close gracefully", async () => {
    const arrayBuffer = new ArrayBuffer(1024);
    const buffer = new InMemoryWritableBuffer(arrayBuffer);
    const writer = AvroWriter.toBuffer(buffer, { schema: SIMPLE_SCHEMA });

    for (const record of SAMPLE_RECORDS) {
      await writer.append(record);
    }
    await writer.close();
    await writer.close(); // Should not error

    const bufferData = buffer.getBufferCopy();
    const records = await readAllRecords(bufferData);
    assertEquals(records, SAMPLE_RECORDS);
  });

  it("handles files with empty blocks", async () => {
    // This test verifies that the Avro writer and reader can handle files containing empty blocks.
    // Empty blocks can occur in Avro files and should be skipped by readers without issues.
    // The test writes some records, manually inserts empty blocks, writes more records, and ensures all records are read back correctly.
    // Use a fixed sync marker for testing
    const syncMarker = new Uint8Array(16);
    for (let i = 0; i < 16; i++) {
      syncMarker[i] = i;
    }

    const arrayBuffer = new ArrayBuffer(2048);
    const buffer = new InMemoryWritableBuffer(arrayBuffer);
    const writer = AvroWriter.toBuffer(buffer, {
      schema: SIMPLE_SCHEMA,
      syncMarker,
    });

    // Write first record
    await writer.append(SAMPLE_RECORDS[0]);
    await writer.flushBlock();

    // Manually write an empty block
    const tap = new WritableTap(buffer);
    const emptyBlock = {
      count: 0n,
      data: new Uint8Array(0),
      sync: syncMarker,
    };
    await BLOCK_TYPE.write(tap, emptyBlock);

    // Write second record
    await writer.append(SAMPLE_RECORDS[1]);
    await writer.flushBlock();

    // Manually write another empty block
    await BLOCK_TYPE.write(tap, emptyBlock);

    // Write remaining records
    for (let i = 2; i < SAMPLE_RECORDS.length; i++) {
      await writer.append(SAMPLE_RECORDS[i]);
    }
    await writer.close();

    const bufferData = buffer.getBufferCopy();
    const records = await readAllRecords(bufferData);
    assertEquals(records, SAMPLE_RECORDS);
  });
});

function concatChunks(chunks: Uint8Array[]): Uint8Array {
  return concatUint8Arrays(chunks);
}
