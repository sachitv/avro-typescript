/**
 * A synchronous chunk source over in-memory bytes, so in-memory input reaches
 * the synchronous parser through the same {@link ISyncStreamReadableBuffer}
 * path as a stream.
 *
 * This is the synchronous port of `chunksFromBytes` in `chunk_sources.ts`;
 * keep the two in step. There is no synchronous Blob source, since Blobs can
 * only be read asynchronously.
 *
 * @module
 */

import type { ISyncStreamReadableBuffer } from "../streams/streams_sync.ts";
import { assertChunkSize } from "./chunk_sources.ts";

/**
 * Serves `bytes` as views of at most `chunkSize` bytes, in order. The views
 * share `bytes`' memory, so `bytes` must not change while it is read.
 *
 * @param bytes The bytes to serve.
 * @param chunkSize Largest chunk to return; defaults to all of `bytes` at once.
 * @throws RangeError when `chunkSize` is not a positive safe integer.
 */
export function syncChunksFromBytes(
  bytes: Uint8Array,
  chunkSize?: number,
): ISyncStreamReadableBuffer {
  if (chunkSize !== undefined) {
    assertChunkSize(chunkSize);
  }
  // Read once: a decoder that detaches the bytes sets `bytes.length` to 0, which
  // would look like the end of the file.
  const length = bytes.length;
  const size = chunkSize ?? length;
  let offset = 0;
  return {
    readNext(): Uint8Array | undefined {
      if (offset >= length) {
        return undefined;
      }
      const chunk = bytes.subarray(offset, offset + size);
      offset += chunk.length;
      return chunk;
    },
    close(): void {},
  };
}
