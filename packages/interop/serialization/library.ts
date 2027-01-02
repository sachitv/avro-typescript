/*
 * The library to test, and what to do with it. The arguments are the same for
 * every comparison:
 *
 *   --from=0 --to=200            the seeds, without the last
 *   --entry=../../src/mod.ts     what to import
 *   --with=cpp                   the other library, for serialization_others.ts
 */
import { Buffer } from "node:buffer";
import { parseArgs } from "node:util";
import { zstdCompressSync, zstdDecompressSync } from "node:zlib";
import type { Options } from "./convert.ts";
import type { Schema } from "./generate.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

const FIXED_SEEDS = 200;
const { values: args } = parseArgs({
  options: {
    from: { type: "string", default: "0" },
    to: { type: "string", default: String(FIXED_SEEDS) },
    entry: { type: "string", default: "../../src/mod.ts" },
    with: { type: "string", default: "" },
  },
});
export const [FROM, TO] = [Number(args.from), Number(args.to)];
if (![FROM, TO].every(Number.isSafeInteger) || FROM < 0 || FROM >= TO) {
  // Without this, a run without any seed has no problems.
  throw new Error(`There are no seeds from ${args.from} to ${args.to}.`);
}
/** Whether these seeds show every difference that is expected. */
export const HAS_FIXED_SEEDS = FROM === 0 && TO >= FIXED_SEEDS;
/** The other library, if the comparison is for several. */
export const OTHER = args.with;
export const lib = await import(
  new URL(args.entry, new URL("..", import.meta.url)).href
) as typeof import("../../../src/mod.ts");

/** How values are, unless other options are what is tested. */
export const DEFAULT: Options = {
  wrapUnions: "always",
  longEncoding: "bigint",
};
const SYNC_MARKER = new Uint8Array(16).fill(7);
const encodeZstandard = (data: Uint8Array) =>
  new Uint8Array(zstdCompressSync(data));
const decodeZstandard = (data: Uint8Array) =>
  new Uint8Array(zstdDecompressSync(data));
const ASYNC_CODECS = {
  encoders: {
    zstandard: {
      encode: (data: Uint8Array) => Promise.resolve(encodeZstandard(data)),
    },
  },
  decoders: {
    zstandard: {
      decode: (data: Uint8Array) => Promise.resolve(decodeZstandard(data)),
    },
  },
};
const SYNC_CODECS = {
  encoders: { zstandard: { encode: encodeZstandard } },
  decoders: { zstandard: { decode: decodeZstandard } },
};
/** The last is not in the library, so it gets that from us. */
export const CODECS = ["null", "deflate", "zstandard"];

export const readTap = (bytes: Uint8Array) => new lib.ReadableTap(copy(bytes));
export const readSyncTap = (bytes: Uint8Array) =>
  new lib.SyncReadableTap(new lib.SyncInMemoryReadableBuffer(copy(bytes)));
const copy = (bytes: Uint8Array) => bytes.slice().buffer as ArrayBuffer;

/** Each way to read a value from bytes. */
export const readers = (
  type: Any,
  bytes: Uint8Array,
): Record<string, () => Any> => ({
  fromBytes: () => type.fromBytes(bytes),
  readSync: () => type.readSync(readSyncTap(bytes)),
  read: () => type.read(readTap(bytes)),
  // A resolver does not have these.
  ...type.fromBuffer && {
    fromBuffer: () => type.fromBuffer(copy(bytes)),
    fromSyncBuffer: () => type.fromSyncBuffer(copy(bytes)),
  },
});

/** Writes a file in small blocks. */
export async function writeFile(
  schema: Schema,
  values: unknown[],
  codec: string,
  isSync: boolean,
): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  const options = {
    schema,
    codec,
    blockSize: 100,
    syncMarker: SYNC_MARKER,
    ...DEFAULT,
  };
  if (isSync) {
    const sink = new lib.SyncChunkSinkBuffer({
      writeBytes: (data: Uint8Array) => {
        chunks.push(data.slice());
      },
      writeBytesFrom: (data: Uint8Array, offset: number, length: number) => {
        chunks.push(data.slice(offset, offset + length));
      },
      close() {},
    });
    const writer = lib.SyncAvroWriter.toBuffer(sink, {
      ...options,
      encoders: SYNC_CODECS.encoders,
    });
    values.forEach((value) => writer.append(value));
    writer.close();
  } else {
    const stream = new WritableStream<Uint8Array>({
      write(chunk) {
        chunks.push(chunk.slice());
      },
    });
    const writer = lib.AvroWriter.toStream(stream, {
      ...options,
      encoders: ASYNC_CODECS.encoders,
    });
    for (const value of values) {
      await writer.append(value);
    }
    await writer.close();
  }
  return new Uint8Array(Buffer.concat(chunks));
}

/** Reads all values of a file. */
export async function readFile(file: Uint8Array, isSync: boolean) {
  if (isSync) {
    const reader = lib.SyncAvroReader.fromBuffer(file, {
      ...DEFAULT,
      decoders: SYNC_CODECS.decoders,
    });
    return [...reader.iterRecords()];
  }
  const reader = lib.AvroReader.fromBuffer(file, {
    ...DEFAULT,
    decoders: ASYNC_CODECS.decoders,
  });
  return await Array.fromAsync(reader.iterRecords());
}
