import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  AvroReader,
  type AvroReaderInstance,
  type FromStreamOptions,
} from "../avro_reader.ts";
import { SyncAvroReader } from "../avro_reader_sync.ts";
import { TruncatedFileError } from "../serialization/container/errors.ts";
import {
  headerBytes,
  SYNC,
  varint,
  writeContainer,
} from "../serialization/container/test/container_fixtures.ts";
import { SyncChunkSource } from "../serialization/streams/chunk_source_sync.ts";
import { SyncFixedSizeStreamReader } from "../serialization/streams/fixed_size_stream_reader_sync.ts";
import { StreamReadableBuffer } from "../serialization/streams/stream_readable_buffer.ts";

const BYTES = writeContainer(50, { blockSize: 128 });
// A file in a codec that the test supplies the decoder for. It has one block:
// a count of 1 record, a size of 1 byte, the record `false`, and the sync marker.
const CUSTOM_BYTES = Uint8Array.from([
  ...headerBytes([["avro.schema", '"boolean"'], ["avro.codec", "custom"]]),
  ...varint(1),
  ...varint(1),
  0,
  ...SYNC,
]);

/** A stream of `bytes` in small chunks that records whether it was cancelled. */
function trackedStream(bytes: Uint8Array = BYTES) {
  const state = { cancelled: false, served: 0 };
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = bytes.slice(state.served, state.served + 64);
      state.served += chunk.length;
      if (chunk.length === 0) {
        controller.close();
      } else {
        controller.enqueue(chunk);
      }
    },
    cancel() {
      state.cancelled = true;
    },
  });
  return { stream, state };
}

async function withFetch<T>(
  body: ReadableStream<Uint8Array> | null,
  run: () => Promise<T>,
  status = 200,
): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = () => Promise.resolve(new Response(body, { status }));
  try {
    return await run();
  } finally {
    globalThis.fetch = original;
  }
}

async function count(reader: AvroReaderInstance): Promise<number> {
  let n = 0;
  for await (const _ of reader.iterRecords()) {
    n++;
  }
  return n;
}

describe("closing readers", () => {
  it("cancels a download that is not finished, then runs the hook", async () => {
    const { stream, state } = trackedStream();
    let cancelledBeforeHook = false;
    const reader = await withFetch(
      stream,
      () =>
        AvroReader.fromUrl("https://example.com/a.avro", {
          closeHook: () => {
            cancelledBeforeHook = state.cancelled;
          },
        }),
    );
    assertEquals((await reader.iterRecords().next()).done, false);

    await reader.close();
    assert(state.cancelled);
    assert(cancelledBeforeHook);
    assert(state.served < BYTES.length);
  });

  it("passes limits on from fromUrl", async () => {
    const { stream } = trackedStream();
    const reader = await withFetch(
      stream,
      () =>
        AvroReader.fromUrl("https://example.com/a.avro", { maxBlockBytes: 1 }),
    );
    await assertRejects(() => count(reader), Error, "maxBlockBytes (1)");
    await reader.close();
  });

  it("cancels the response when fromUrl fails", async () => {
    const failing = [
      { status: 500, options: {}, message: "500" },
      { status: 200, options: { maxBlockBytes: 0 }, message: "maxBlockBytes" },
    ];
    for (const { status, options, message } of failing) {
      const { stream, state } = trackedStream();
      await assertRejects(
        () =>
          withFetch(
            stream,
            () => AvroReader.fromUrl("https://example.com/a.avro", options),
            status,
          ),
        Error,
        message,
      );
      assert(state.cancelled);
    }
  });

  for (
    const { name, status, options, message } of [
      {
        name: "an HTTP error",
        status: 404,
        options: {},
        message: "Failed to fetch https://example.com/a.avro: 404",
      },
      {
        name: "refused options",
        status: 200,
        options: { maxBlockBytes: 0 },
        message: "maxBlockBytes",
      },
    ]
  ) {
    it(`reports ${name} without waiting for the cancel`, async () => {
      let finishCancel!: () => void;
      const cancelled = new Promise<void>((resolve) => {
        finishCancel = resolve;
      });
      const stream = new ReadableStream<Uint8Array>({
        cancel: () => cancelled,
      });
      const open = () =>
        AvroReader.fromUrl("https://example.com/a.avro", options);
      // Lets the cancel finish if fromUrl does wait for it, so that the test
      // fails instead of hanging.
      let waited = false;
      const timer = setTimeout(() => {
        waited = true;
        finishCancel();
      }, 2000);

      try {
        await assertRejects(
          () => withFetch(stream, open, status),
          Error,
          message,
        );
      } finally {
        clearTimeout(timer);
        finishCancel();
      }
      assertEquals(waited, false);
    });
  }

  it("reports the HTTP error even when cancelling fails", async () => {
    const stream = new ReadableStream<Uint8Array>({
      cancel() {
        throw new Error("cancel failed");
      },
    });
    for (const body of [stream, null]) {
      await assertRejects(
        () =>
          withFetch(
            body,
            () => AvroReader.fromUrl("https://example.com/a.avro"),
            404,
          ),
        Error,
        "Failed to fetch https://example.com/a.avro: 404",
      );
    }
  });

  it("does not keep a stream locked when its options are refused", () => {
    const { stream } = trackedStream();
    assertThrows(
      () => AvroReader.fromStream(stream, { maxHeaderBytes: 0 }),
      RangeError,
    );
    assertEquals(stream.locked, false);
  });

  it("runs the hook once, and waits for it in every close call", async () => {
    let calls = 0;
    let finished = false;
    const reader = AvroReader.fromBuffer(BYTES, {
      closeHook: async () => {
        calls++;
        await new Promise((resolve) => setTimeout(resolve, 1));
        finished = true;
      },
    });
    const first = reader.close();
    await reader.close();
    assert(finished);
    await first;
    assertEquals(calls, 1);
  });

  it("runs the hook once when it closes the reader again", async () => {
    let calls = 0;
    let nested: Promise<void> | undefined;
    const reader = AvroReader.fromBuffer(BYTES, {
      closeHook: () => {
        calls++;
        nested = reader.close();
      },
    });
    const outer = reader.close();
    await outer;
    assertStrictEquals(nested, outer);
    assertEquals(calls, 1);
  });

  it("does not wait forever for a hook that returns close()", async () => {
    let calls = 0;
    const readers: AvroReaderInstance[] = [];
    const optionsFor = (index: number) => ({
      closeHook: () => {
        calls++;
        return readers[index].close();
      },
    });
    readers.push(AvroReader.fromBuffer(BYTES, optionsFor(0)));
    readers.push(
      AvroReader.fromStream(trackedStream().stream, optionsFor(1)),
      await withFetch(
        trackedStream().stream,
        () => AvroReader.fromUrl("https://example.com/a.avro", optionsFor(2)),
      ),
      AvroReader.fromBlob(new Blob([BYTES.slice()]), optionsFor(3)),
    );
    for (const reader of readers) {
      await reader.close();
    }
    assertEquals(calls, 4);
  });

  it("calls the hook on the options it came from", async () => {
    const receivers: unknown[] = [];
    const options = {
      closeHook() {
        receivers.push(this);
      },
    };
    const readers = [
      AvroReader.fromBuffer(BYTES, options),
      AvroReader.fromBlob(new Blob([BYTES.slice()]), options),
      AvroReader.fromStream(trackedStream().stream, options),
      await withFetch(
        trackedStream().stream,
        () => AvroReader.fromUrl("https://example.com/a.avro", options),
      ),
      SyncAvroReader.fromBuffer(BYTES, options),
    ];
    for (const reader of readers) {
      await reader.close();
    }
    assertEquals(receivers.length, 5);
    assert(receivers.every((receiver) => receiver === options));
  });

  it("runs the hook the options had when each reader was opened", async () => {
    const calls: string[] = [];
    const source = new SyncFixedSizeStreamReader(new Uint8Array(), 1);
    const options = { closeHook: () => void calls.push("first") };
    const readers = [
      AvroReader.fromBuffer(BYTES, options),
      SyncAvroReader.fromBuffer(BYTES, options),
      SyncAvroReader.fromStream(source, options),
    ];
    const opening = withFetch(
      trackedStream().stream,
      () => AvroReader.fromUrl("https://example.com/a.avro", options),
    );
    options.closeHook = () => void calls.push("second");
    for (const reader of [...readers, await opening]) {
      await reader.close();
    }
    assertEquals(calls, ["first", "first", "first", "first"]);
  });

  it("does not wait for the download to finish cancelling", async () => {
    let cancelled = false;
    const stream = new ReadableStream<Uint8Array>({
      cancel() {
        cancelled = true;
        return new Promise(() => {});
      },
    });
    let hookRan = false;
    const reader = await withFetch(
      stream,
      () =>
        AvroReader.fromUrl("https://example.com/a.avro", {
          closeHook: () => {
            hookRan = true;
          },
        }),
    );
    await reader.close();
    assert(cancelled);
    assert(hookRan);
  });

  it("runs the sync hook once when it closes the reader again", () => {
    let calls = 0;
    const reader = SyncAvroReader.fromBuffer(BYTES, {
      closeHook: () => {
        calls++;
        reader.close();
      },
    });
    reader.close();
    assertEquals(calls, 1);
  });

  it("releases a caller's stream without cancelling it", async () => {
    const { stream, state } = trackedStream();
    let lockedInHook = true;
    const reader = AvroReader.fromStream(stream, {
      closeHook: () => {
        lockedInHook = stream.locked;
      },
    });
    await reader.getHeader();
    assert(stream.locked);

    await reader.close();
    assertEquals(lockedInHook, false);
    assertEquals(state.cancelled, false);
    await stream.cancel();
  });

  it("stops a reader that is still waiting for data", async () => {
    const stream = new ReadableStream<Uint8Array>();
    const reader = AvroReader.fromStream(stream);
    const header = assertRejects(() => reader.getHeader(), Error, "was closed");
    await reader.close();
    await header;
  });

  for (const name of ["fromStream", "fromUrl"]) {
    let cancelled!: () => boolean;
    const open = async (options: FromStreamOptions = {}) => {
      const { stream, state } = trackedStream();
      cancelled = () => state.cancelled;
      return name === "fromStream"
        ? AvroReader.fromStream(stream, options)
        : await withFetch(
          stream,
          () => AvroReader.fromUrl("https://example.com/a.avro", options),
        );
    };

    it(`reads no more of a ${name} reader once it is closed`, async () => {
      const reader = await open();
      const records = reader.iterRecords();
      await records.next();
      await reader.close();
      await assertRejects(() => records.next(), Error, "was closed");
    });

    it(`finishes closing a ${name} reader if its source fails`, async () => {
      const original = StreamReadableBuffer.prototype.close;
      StreamReadableBuffer.prototype.close = async function () {
        await original.call(this);
        throw new Error("close failure");
      };
      try {
        let hooks = 0;
        const reader = await open({ closeHook: () => void hooks++ });
        await reader.getHeader();
        await reader.close();
        assertEquals(hooks, 1);
        assertEquals(cancelled(), name === "fromUrl");
        await assertRejects(() => count(reader), Error, "was closed");
      } finally {
        StreamReadableBuffer.prototype.close = original;
      }
    });

    it(`does not wait for a decoder to close a ${name} reader`, async () => {
      let started!: () => void;
      const decoding = new Promise<void>((resolve) => {
        started = resolve;
      });
      let finish!: () => void;
      const gate = new Promise<void>((resolve) => {
        finish = resolve;
      });
      let calls = 0;
      const custom = {
        async decode(data: Uint8Array) {
          started();
          await gate;
          return data;
        },
      };
      const { stream } = trackedStream(CUSTOM_BYTES);
      const options = {
        decoders: { custom },
        closeHook: () => void calls++,
      };
      const reader = name === "fromStream"
        ? AvroReader.fromStream(stream, options)
        : await withFetch(
          stream,
          () => AvroReader.fromUrl("https://example.com/a.avro", options),
        );
      const pending = assertRejects(
        () => reader.iterRecords().next(),
        Error,
        "was closed",
      );
      await decoding;

      await reader.close();
      await reader.close();
      assertEquals(calls, 1);
      finish();
      await pending;
    });
  }

  // Stopped 20 bytes in, inside the header, and 20 bytes short, inside a block.
  for (const served of [20, BYTES.length - 20]) {
    it(`reports being closed while waiting for byte ${served}`, async () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          // Then never sends more, like a stalled download.
          controller.enqueue(BYTES.slice(0, served));
        },
      });
      const reader = AvroReader.fromStream(stream);
      const pending = assertRejects(() => count(reader), Error, "was closed");
      // Lets the reader use up what was sent and wait for more.
      await new Promise((resolve) => setTimeout(resolve));

      await reader.close();

      await pending;
      await assertRejects(() => count(reader), Error, "was closed");
    });
  }

  it("does not change what a decoder was given when its stream is read again", async () => {
    // One buffer that the stream fills again for each read, as a byte stream or
    // a source with its own buffer pool may do.
    const buffer = CUSTOM_BYTES.slice();
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.enqueue(buffer);
      },
    }, { highWaterMark: 0 });
    const decoding = Promise.withResolvers<Uint8Array>();
    const gate = Promise.withResolvers<void>();
    const custom = {
      async decode(data: Uint8Array) {
        decoding.resolve(data);
        await gate.promise;
        return data;
      },
    };
    const reader = AvroReader.fromStream(stream, { decoders: { custom } });
    const pending = assertRejects(() => count(reader), Error, "was closed");
    const input = await decoding.promise;

    await reader.close();
    // Closing unlocked the stream, so its next user may overwrite the buffer.
    await stream.getReader().read();
    buffer.fill(0xff);

    // Still the block's one record, `false`.
    assertEquals(input, Uint8Array.of(0));
    gate.resolve();
    await pending;
  });

  it("stops buffer and Blob readers at once, even partway through a block", async () => {
    const readers = [
      AvroReader.fromBuffer(BYTES),
      AvroReader.fromBlob(new Blob([BYTES.slice()])),
    ];
    for (const reader of readers) {
      const records = reader.iterRecords();
      await records.next();
      // Not awaited, since reading must fail from the call on.
      const closed = reader.close();
      await assertRejects(
        () => records.next(),
        Error,
        "This reader was closed",
      );
      await closed;
    }
    const sync = SyncAvroReader.fromBuffer(BYTES);
    const records = sync.iterRecords();
    records.next();
    sync.close();
    assertThrows(() => records.next(), Error, "This reader was closed");
  });

  it("runs the hooks of buffer and Blob readers", async () => {
    let calls = 0;
    const closeHook = () => {
      calls++;
    };
    const buffer = AvroReader.fromBuffer(BYTES, { closeHook });
    const blob = AvroReader.fromBlob(new Blob([BYTES.slice()]), { closeHook });
    assertEquals([await count(buffer), await count(blob)], [50, 50]);
    await buffer.close();
    await blob.close();
    assertEquals(calls, 2);
  });
});

describe("chunkSize", () => {
  it("does not change what is read", async () => {
    for (const chunkSize of [1, 100, 1 << 20]) {
      const blob = new Blob([BYTES.slice()]);
      assertEquals(
        await count(AvroReader.fromBuffer(BYTES, { chunkSize })),
        50,
      );
      assertEquals(await count(AvroReader.fromBlob(blob, { chunkSize })), 50);
      const sync = SyncAvroReader.fromBuffer(BYTES.slice().buffer, {
        chunkSize,
      });
      assertEquals(Array.from(sync.iterRecords()).length, 50);
    }
  });

  it("must be a positive integer", () => {
    const options = { chunkSize: 0 };
    assertThrows(() => AvroReader.fromBuffer(BYTES, options), RangeError);
    assertThrows(() => AvroReader.fromBlob(new Blob(), options), RangeError);
    assertThrows(() => SyncAvroReader.fromBuffer(BYTES, options), RangeError);
  });
});

describe("fromBuffer", () => {
  it("refuses input that is not bytes", () => {
    for (const input of [undefined, new Blob(), { read() {} }]) {
      for (const Reader of [AvroReader, SyncAvroReader]) {
        assertThrows(
          () => Reader.fromBuffer(input as unknown as Uint8Array),
          TypeError,
          "Expected an ArrayBuffer or Uint8Array, got [object",
        );
      }
    }
  });
});

describe("iterating again", () => {
  it("throws the same error again after a failed read", async () => {
    // Otherwise a file whose first read failed would look empty.
    const blob = new Blob([BYTES.slice()]);
    const slice = blob.slice.bind(blob);
    blob.slice = () => {
      blob.slice = slice;
      throw new Error("read failed");
    };
    const reader = AvroReader.fromBlob(blob);
    const first = await assertRejects(
      () => count(reader),
      Error,
      "read failed",
    );
    // Reading would work now, but must not go on after an error.
    await reader.getHeader();
    assertStrictEquals(await assertRejects(() => count(reader)), first);

    const sync = SyncAvroReader.fromStream(
      new class extends SyncChunkSource {
        readNext(): undefined {
          throw new Error("read failed");
        }

        close() {}
      }(),
    );
    const read = () => Array.from(sync.iterRecords());
    assertStrictEquals(assertThrows(read), assertThrows(read));
  });

  it("throws the same error again partway through the file", async () => {
    const cut = BYTES.subarray(0, BYTES.length - 1);
    const reader = AvroReader.fromBuffer(cut);
    const first = await assertRejects(() => count(reader), TruncatedFileError);
    // The next read must throw, without going over earlier records again.
    const again = await assertRejects(() => reader.iterRecords().next());
    assertStrictEquals(again, first);
    const sync = SyncAvroReader.fromBuffer(cut);
    const syncFirst = assertThrows(() => Array.from(sync.iterRecords()));
    assertStrictEquals(
      assertThrows(() => sync.iterRecords().next()),
      syncFirst,
    );
  });

  it("throws the same error for reads that were already waiting", async () => {
    const records = AvroReader.fromBuffer(Uint8Array.of(0)).iterRecords();
    const [first, second] = await Promise.allSettled([
      records.next(),
      records.next(),
    ]);
    assert(first.status === "rejected" && second.status === "rejected");
    assertStrictEquals(second.reason, first.reason);
  });

  it("reads files whose schema has an unused default we cannot use", async () => {
    // The default is valid Avro. No record needs it, so it must not matter.
    const field = { name: "s", type: ["string", "null"], default: "ready" };
    const values = { type: "record", name: "V", fields: [field] };
    const bytes = Uint8Array.from([
      ...headerBytes([
        ["avro.schema", JSON.stringify({ type: "map", values })],
      ]),
      ...varint(1),
      ...varint(1),
      0,
      ...SYNC,
    ]);
    assertEquals(await count(AvroReader.fromBuffer(bytes)), 1);
    const sync = SyncAvroReader.fromBuffer(bytes);
    assertEquals(Array.from(sync.iterRecords()).length, 1);
  });

  it("ends once every record is read, and stays ended", async () => {
    const reader = AvroReader.fromBuffer(BYTES);
    assertEquals([await count(reader), await count(reader)], [50, 0]);
    const sync = SyncAvroReader.fromBuffer(BYTES);
    assertEquals(Array.from(sync.iterRecords()).length, 50);
    assertEquals(Array.from(sync.iterRecords()).length, 0);
  });

  it("keeps the same iterator while there is no error", async () => {
    const reader = AvroReader.fromBuffer(BYTES);
    await reader.iterRecords().next();
    assertEquals(await count(reader), 49);
    const sync = SyncAvroReader.fromBuffer(BYTES);
    sync.iterRecords().next();
    assertEquals(Array.from(sync.iterRecords()).length, 49);
  });
});
