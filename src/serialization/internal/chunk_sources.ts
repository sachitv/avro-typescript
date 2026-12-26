/**
 * Chunk sources over in-memory bytes and Blobs, so every input reaches the
 * parsers through the same {@link ChunkSource} path as a stream.
 *
 * `chunkSize` only matters for inputs the library cuts up itself. Bytes are
 * served as one chunk by default: the whole buffer as a view, so every block
 * is a view with no copy. A Blob is read one `slice().arrayBuffer()` per chunk,
 * 1 MiB by default, so a large Blob is never read into memory at once.
 *
 * `syncChunksFromBytes` in `chunk_sources_sync.ts` is the synchronous port of
 * `chunksFromBytes`; keep the two in step.
 *
 * @module
 */

import { ChunkSource } from "../streams/chunk_source.ts";
import { isUint8Array } from "./is_uint8_array.ts";

/** Default chunk size for Blobs: 1 MiB. */
export const DEFAULT_BLOB_CHUNK_SIZE = 1024 * 1024;

/**
 * Checks a `chunkSize` option.
 * @throws RangeError when `chunkSize` is not a positive safe integer.
 */
export function assertChunkSize(chunkSize: number): void {
  if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
    throw new RangeError(
      `chunkSize must be a positive safe integer, got ${chunkSize}`,
    );
  }
}

/**
 * Views in-memory input as bytes.
 *
 * @param input An `ArrayBuffer` or `Uint8Array`, from a caller that may not be
 * type-checked.
 * @throws TypeError for anything else, which would otherwise look like an
 * empty file.
 */
export function viewBytes(input: ArrayBuffer | Uint8Array): Uint8Array {
  if (isUint8Array(input)) {
    return input;
  }
  const tag = Object.prototype.toString.call(input);
  if (tag !== "[object ArrayBuffer]" && tag !== "[object SharedArrayBuffer]") {
    throw new TypeError(`Expected an ArrayBuffer or Uint8Array, got ${tag}`);
  }
  return new Uint8Array(input);
}

/**
 * Serves `bytes` as views of at most `chunkSize` bytes, in order. The views
 * share `bytes`' memory, so `bytes` must not change while it is read.
 *
 * @param bytes The bytes to serve.
 * @param chunkSize Largest chunk to return; defaults to all of `bytes` at once.
 * @throws RangeError when `chunkSize` is not a positive safe integer.
 */
export function chunksFromBytes(
  bytes: Uint8Array,
  chunkSize?: number,
): ChunkSource {
  if (chunkSize !== undefined) {
    assertChunkSize(chunkSize);
  }
  // Fixed here, since `bytes.length` changes if a decoder detaches the buffer or
  // it shrinks. Reading then fails or ends, rather than ending early or looping.
  const length = bytes.length;
  const size = chunkSize ?? length;
  let offset = 0;
  return new class extends ChunkSource {
    readNext(): Promise<Uint8Array | undefined> {
      if (offset >= length) {
        return Promise.resolve(undefined);
      }
      const chunk = bytes.subarray(offset, offset + size);
      offset += size;
      return Promise.resolve(chunk);
    }

    close(): Promise<void> {
      return Promise.resolve();
    }
  }();
}

/**
 * Serves `blob` in chunks of at most `chunkSize` bytes, reading each with
 * `slice().arrayBuffer()` only when it is asked for. Calls to `readNext` may
 * overlap: they are served in order.
 *
 * @param blob The Blob to serve.
 * @param chunkSize Largest chunk to return; defaults to
 * {@link DEFAULT_BLOB_CHUNK_SIZE}.
 * @throws RangeError when `chunkSize` is not a positive safe integer.
 */
export function chunksFromBlob(
  blob: Blob,
  chunkSize: number = DEFAULT_BLOB_CHUNK_SIZE,
): ChunkSource {
  assertChunkSize(chunkSize);
  let offset = 0;
  const readChunk = async (): Promise<Uint8Array | undefined> => {
    if (offset >= blob.size) {
      return undefined;
    }
    const end = Math.min(offset + chunkSize, blob.size);
    const chunk = new Uint8Array(await blob.slice(offset, end).arrayBuffer());
    offset = end;
    return chunk;
  };
  // Each read starts when the previous one settles, so calls made before
  // earlier ones finish still get consecutive chunks, and a failed read leaves
  // the offset where it was for the next call to retry.
  let previous: Promise<unknown> = Promise.resolve();
  return new class extends ChunkSource {
    readNext(): Promise<Uint8Array | undefined> {
      const read = previous.then(readChunk, readChunk);
      previous = read;
      return read;
    }

    close(): Promise<void> {
      return Promise.resolve();
    }
  }();
}
