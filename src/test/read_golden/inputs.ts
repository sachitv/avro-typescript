import { AvroReader } from "../../avro_reader.ts";
import { SyncAvroReader } from "../../avro_reader_sync.ts";
import {
  InMemoryReadableBuffer,
} from "../../serialization/buffers/in_memory_buffer.ts";
import {
  SyncInMemoryReadableBuffer,
} from "../../serialization/buffers/in_memory_buffer_sync.ts";
import { SyncFixedSizeStreamReader } from "../../serialization/streams/fixed_size_stream_reader_sync.ts";
import type { ParsedAvroHeader } from "../../serialization/avro_file_parser.ts";
import { type GoldenCase, structureOffsets } from "./corpus.ts";

/** A reader opened through one input, with sync readers made to look async. */
export interface OpenedReader {
  getHeader(): Promise<ParsedAvroHeader>;
  iterRecords(): AsyncIterableIterator<unknown>;
}

/** Wraps a reader's sync record iterator, a generator, as an async one. */
function asAsync(
  iterator: Generator<unknown>,
): AsyncIterableIterator<unknown> {
  return {
    next: () => Promise.resolve(iterator.next()),
    return: (value?: unknown) => Promise.resolve(iterator.return(value)),
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.slice().buffer;
}

/** A stream of `bytes` cut at `cuts` (increasing offsets). */
function cutStream(
  bytes: Uint8Array,
  cuts: number[],
): ReadableStream<Uint8Array> {
  const bounds = [
    ...cuts.filter((c) => c > 0 && c < bytes.length),
    bytes.length,
  ];
  let start = 0;
  let next = 0;
  return new ReadableStream({
    pull(controller) {
      if (start >= bytes.length) {
        controller.close();
        return;
      }
      const end = bounds[next++];
      controller.enqueue(bytes.slice(start, end));
      start = end;
    },
  });
}

function chunkedStream(
  bytes: Uint8Array,
  chunkSize: number,
): ReadableStream<Uint8Array> {
  const cuts = [];
  for (let at = chunkSize; at < bytes.length; at += chunkSize) {
    cuts.push(at);
  }
  return cutStream(bytes, cuts);
}

/** Opens a reader over a case through one input. */
export type Opener = (c: GoldenCase) => OpenedReader;

function asyncOpener(
  open: (c: GoldenCase) => ReturnType<typeof AvroReader.fromBlob>,
): Opener {
  return (c) => {
    const reader = open(c);
    return {
      getHeader: () => reader.getHeader(),
      iterRecords: () => reader.iterRecords(),
    };
  };
}

function syncOpener(
  open: (c: GoldenCase) => ReturnType<typeof SyncAvroReader.fromBuffer>,
): Opener {
  return (c) => {
    const reader = open(c);
    return {
      getHeader: () => Promise.resolve().then(() => reader.getHeader()),
      iterRecords: () => asAsync(reader.iterRecords() as Generator<unknown>),
    };
  };
}

/** Every reader input the corpus is read through, by name. */
export const INPUTS: Readonly<Record<string, Opener>> = Object.freeze({
  "async-buffer": asyncOpener((c) =>
    AvroReader.fromBuffer(new InMemoryReadableBuffer(toArrayBuffer(c.bytes)), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  "async-blob": asyncOpener((c) =>
    AvroReader.fromBlob(new Blob([toArrayBuffer(c.bytes)]), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  "async-stream-1": asyncOpener((c) =>
    AvroReader.fromStream(chunkedStream(c.bytes, 1), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  "async-stream-7": asyncOpener((c) =>
    AvroReader.fromStream(chunkedStream(c.bytes, 7), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  // Chunks end exactly at the header, block heads, sync-marker midpoints, and
  // block ends.
  "async-stream-aligned": asyncOpener((c) =>
    AvroReader.fromStream(cutStream(c.bytes, structureOffsets(c.bytes)), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  "async-stream-64k": asyncOpener((c) =>
    AvroReader.fromStream(chunkedStream(c.bytes, 64 * 1024), {
      readerSchema: c.readerSchema,
      decoders: c.decoders,
    })
  ),
  "sync-buffer": syncOpener((c) =>
    SyncAvroReader.fromBuffer(
      new SyncInMemoryReadableBuffer(toArrayBuffer(c.bytes)),
      { readerSchema: c.readerSchema, decoders: c.syncDecoders },
    )
  ),
  "sync-stream-1": syncOpener((c) =>
    SyncAvroReader.fromStream(
      new SyncFixedSizeStreamReader(c.bytes.slice(), 1),
      {
        readerSchema: c.readerSchema,
        decoders: c.syncDecoders,
      },
    )
  ),
  "sync-stream-7": syncOpener((c) =>
    SyncAvroReader.fromStream(
      new SyncFixedSizeStreamReader(c.bytes.slice(), 7),
      {
        readerSchema: c.readerSchema,
        decoders: c.syncDecoders,
      },
    )
  ),
});
