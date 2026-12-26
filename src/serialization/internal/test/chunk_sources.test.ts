import {
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import vm from "node:vm";
import type { IStreamReadableBuffer } from "../../streams/streams.ts";
import type { ISyncStreamReadableBuffer } from "../../streams/streams_sync.ts";
import {
  chunksFromBlob,
  chunksFromBytes,
  DEFAULT_BLOB_CHUNK_SIZE,
  viewBytes,
} from "../chunk_sources.ts";
import { syncChunksFromBytes } from "../chunk_sources_sync.ts";
import { fileBytes } from "./fixtures.ts";

async function drain(source: IStreamReadableBuffer): Promise<Uint8Array[]> {
  const chunks: Uint8Array[] = [];
  for (let c = await source.readNext(); c; c = await source.readNext()) {
    chunks.push(c);
  }
  return chunks;
}

function drainSync(source: ISyncStreamReadableBuffer): Uint8Array[] {
  const chunks: Uint8Array[] = [];
  for (let c = source.readNext(); c; c = source.readNext()) {
    chunks.push(c);
  }
  return chunks;
}

const INVALID_CHUNK_SIZES = [0, -1, 1.5, NaN, Infinity];

describe("viewBytes", () => {
  it("accepts bytes from another realm", () => {
    const foreignBytes = vm.runInNewContext(
      "new Uint8Array([1,2,3])",
    ) as Uint8Array;
    assertEquals(foreignBytes instanceof Uint8Array, false);
    assertStrictEquals(viewBytes(foreignBytes), foreignBytes);

    const foreignBuffer = vm.runInNewContext(
      "new Uint8Array([1,2,3]).buffer",
    ) as ArrayBuffer;
    assertEquals(foreignBuffer instanceof ArrayBuffer, false);
    const viewed = viewBytes(foreignBuffer);
    assertEquals(Array.from(viewed), [1, 2, 3]);
    assertStrictEquals(viewed.buffer, foreignBuffer);
  });
});

describe("chunksFromBytes", () => {
  it("serves the whole buffer as one view by default", async () => {
    const bytes = fileBytes(10).subarray(2);
    const chunks = await drain(chunksFromBytes(bytes));

    assertEquals(chunks.length, 1);
    assertEquals(chunks[0].buffer, bytes.buffer);
    assertEquals(chunks[0].byteOffset, 2);
    assertEquals(chunks[0], bytes);
  });

  it("serves views of at most chunkSize bytes", async () => {
    const bytes = fileBytes(10);
    const chunks = await drain(chunksFromBytes(bytes, 4));

    assertEquals(chunks, [
      bytes.subarray(0, 4),
      bytes.subarray(4, 8),
      bytes.subarray(8),
    ]);
    assertEquals(chunks[2].buffer, bytes.buffer);
  });

  it("ends at once for empty bytes", async () => {
    assertEquals(await drain(chunksFromBytes(new Uint8Array(0))), []);
  });

  it("keeps returning undefined after the end", async () => {
    const source = chunksFromBytes(fileBytes(2));
    await drain(source);
    assertEquals(await source.readNext(), undefined);
    await source.close();
  });

  it("rejects a chunkSize that is not a positive safe integer", () => {
    for (const size of INVALID_CHUNK_SIZES) {
      assertThrows(
        () => chunksFromBytes(fileBytes(2), size),
        RangeError,
        "chunkSize must be a positive safe integer",
      );
    }
  });
});

describe("chunksFromBlob", () => {
  it("reads 1 MiB chunks by default", async () => {
    const bytes = fileBytes(DEFAULT_BLOB_CHUNK_SIZE * 2 + 5);
    const chunks = await drain(chunksFromBlob(new Blob([bytes])));

    assertEquals(chunks.map((c) => c.length), [
      DEFAULT_BLOB_CHUNK_SIZE,
      DEFAULT_BLOB_CHUNK_SIZE,
      5,
    ]);
    assertEquals(chunks[2], bytes.subarray(DEFAULT_BLOB_CHUNK_SIZE * 2));
  });

  it("reads chunks of chunkSize", async () => {
    const bytes = fileBytes(10);
    const chunks = await drain(chunksFromBlob(new Blob([bytes]), 4));

    assertEquals(chunks, [
      bytes.subarray(0, 4),
      bytes.subarray(4, 8),
      bytes.subarray(8),
    ]);
  });

  it("serves overlapping readNext calls consecutive chunks", async () => {
    const bytes = fileBytes(10);
    const source = chunksFromBlob(new Blob([bytes]), 4);

    const chunks = await Promise.all([
      source.readNext(),
      source.readNext(),
      source.readNext(),
      source.readNext(),
    ]);

    assertEquals(chunks, [
      bytes.subarray(0, 4),
      bytes.subarray(4, 8),
      bytes.subarray(8),
      undefined,
    ]);
  });

  it("reads the same range again after a failed read", async () => {
    const bytes = fileBytes(8);
    const blob = new Blob([bytes]);
    let fail = true;
    const flaky = {
      size: blob.size,
      slice(start: number, end: number) {
        const part = blob.slice(start, end);
        return {
          arrayBuffer(): Promise<ArrayBuffer> {
            if (fail) {
              fail = false;
              return Promise.reject(new TypeError("network"));
            }
            return part.arrayBuffer();
          },
        };
      },
    } as unknown as Blob;
    const source = chunksFromBlob(flaky, 4);

    const first = source.readNext();
    const second = source.readNext();

    await assertRejects(() => first, TypeError, "network");
    assertEquals(await second, bytes.subarray(0, 4));
    assertEquals(await source.readNext(), bytes.subarray(4, 8));
  });

  it("ends at once for an empty Blob", async () => {
    const source = chunksFromBlob(new Blob([]));
    assertEquals(await drain(source), []);
    await source.close();
  });

  it("rejects a chunkSize that is not a positive safe integer", () => {
    for (const size of INVALID_CHUNK_SIZES) {
      assertThrows(
        () => chunksFromBlob(new Blob([]), size),
        RangeError,
        "chunkSize must be a positive safe integer",
      );
    }
  });
});

describe("syncChunksFromBytes", () => {
  it("serves the whole buffer as one view by default", () => {
    const bytes = fileBytes(10).subarray(2);
    const chunks = drainSync(syncChunksFromBytes(bytes));

    assertEquals(chunks.length, 1);
    assertEquals(chunks[0].buffer, bytes.buffer);
    assertEquals(chunks[0].byteOffset, 2);
    assertEquals(chunks[0], bytes);
  });

  it("serves views of at most chunkSize bytes", () => {
    const bytes = fileBytes(10);
    const chunks = drainSync(syncChunksFromBytes(bytes, 4));

    assertEquals(chunks, [
      bytes.subarray(0, 4),
      bytes.subarray(4, 8),
      bytes.subarray(8),
    ]);
    assertEquals(chunks[2].buffer, bytes.buffer);
  });

  it("ends at once for empty bytes", () => {
    assertEquals(drainSync(syncChunksFromBytes(new Uint8Array(0))), []);
  });

  it("keeps returning undefined after the end", () => {
    const source = syncChunksFromBytes(fileBytes(2));
    drainSync(source);
    assertEquals(source.readNext(), undefined);
    source.close();
  });

  it("rejects a chunkSize that is not a positive safe integer", () => {
    for (const size of INVALID_CHUNK_SIZES) {
      assertThrows(
        () => syncChunksFromBytes(fileBytes(2), size),
        RangeError,
        "chunkSize must be a positive safe integer",
      );
    }
  });
});

it("chunksFromBytes ends when the bytes' buffer shrinks", async () => {
  const buffer = new ArrayBuffer(8, { maxByteLength: 8 });
  const chunks = chunksFromBytes(new Uint8Array(buffer), 4);
  await chunks.readNext();
  buffer.resize(2);
  await chunks.readNext();
  assertEquals(await chunks.readNext(), undefined);
});

it("syncChunksFromBytes ends when the bytes' buffer shrinks", () => {
  const buffer = new ArrayBuffer(8, { maxByteLength: 8 });
  const chunks = syncChunksFromBytes(new Uint8Array(buffer), 4);
  chunks.readNext();
  buffer.resize(2);
  chunks.readNext();
  assertEquals(chunks.readNext(), undefined);
});
