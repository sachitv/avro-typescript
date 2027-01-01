import type { Block } from "../block_iterator.ts";
import { ChunkSource } from "../../streams/chunk_source.ts";
import { SyncChunkSource } from "../../streams/chunk_source_sync.ts";

/** Bytes whose values are their offsets (mod 256). */
export function fileBytes(length: number): Uint8Array<ArrayBuffer> {
  return Uint8Array.from({ length }, (_, i) => i & 0xff);
}

/** Splits `bytes` into chunks of the given sizes (the last takes the rest). */
export function split(bytes: Uint8Array, ...sizes: number[]): Uint8Array[] {
  const chunks: Uint8Array[] = [];
  let at = 0;
  for (const size of sizes) {
    chunks.push(bytes.slice(at, at + size));
    at += size;
  }
  chunks.push(bytes.slice(at));
  return chunks;
}

/** Serves `chunks` in order, counting `readNext` calls. */
export class ListSource extends ChunkSource {
  calls = 0;
  #chunks: Uint8Array[];

  constructor(chunks: Uint8Array[]) {
    super();
    this.#chunks = [...chunks];
  }

  readNext(): Promise<Uint8Array | undefined> {
    this.calls++;
    return Promise.resolve(this.#chunks.shift());
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

/** Synchronous port of {@link ListSource}. */
export class SyncListSource extends SyncChunkSource {
  calls = 0;
  #chunks: Uint8Array[];

  constructor(chunks: Uint8Array[]) {
    super();
    this.#chunks = [...chunks];
  }

  readNext(): Uint8Array | undefined {
    this.calls++;
    return this.#chunks.shift();
  }

  close(): void {}
}

/**
 * Serves `bytes` in chunks of `size` through one buffer that is overwritten
 * on every read, so each chunk is valid only until the next read.
 */
export function reusingSource(
  bytes: Uint8Array,
  size: number,
): ChunkSource {
  const buffer = new Uint8Array(size);
  let at = 0;
  return new class extends ChunkSource {
    readNext(): Promise<Uint8Array | undefined> {
      const chunk = bytes.subarray(at, at + size);
      at += chunk.length;
      buffer.fill(0xee);
      buffer.set(chunk);
      return Promise.resolve(
        chunk.length === 0 ? undefined : buffer.subarray(0, chunk.length),
      );
    }

    close(): Promise<void> {
      return Promise.resolve();
    }
  }();
}

/**
 * Synchronous port of {@link reusingSource}: serves `bytes` in chunks of
 * `size` through one buffer that is overwritten on every read.
 */
export function syncReusingSource(
  bytes: Uint8Array,
  size: number,
): SyncChunkSource {
  const buffer = new Uint8Array(size);
  let at = 0;
  return new class extends SyncChunkSource {
    readNext(): Uint8Array | undefined {
      const chunk = bytes.subarray(at, at + size);
      at += chunk.length;
      buffer.fill(0xee);
      buffer.set(chunk);
      return chunk.length === 0 ? undefined : buffer.subarray(0, chunk.length);
    }

    close(): void {}
  }();
}

/** A block that returns the values, or throws those that are errors. */
export function blockOf(...values: unknown[]): Block {
  return {
    get left() {
      return values.length;
    },
    read() {
      const value = values.shift();
      if (value instanceof Error) {
        throw value;
      }
      return value;
    },
    assertComplete() {},
  };
}
