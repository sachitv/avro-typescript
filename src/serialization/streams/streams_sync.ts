/**
 * Interfaces describing synchronous stream-backed readable and writable buffers.
 */

/**
 * Interface describing a readable buffer backed by a synchronous stream-like source.
 * This provides sequential access to byte chunks without relying on async primitives.
 */
export interface ISyncStreamReadableBuffer {
  /**
   * Reads the next chunk of data from the stream.
   *
   * The chunk only has to stay unchanged until the next call, so an
   * implementation may reuse one buffer for every chunk.
   *
   * Returns undefined when the stream is exhausted.
   */
  readNext(): Uint8Array | undefined;

  /**
   * Closes the stream and releases any held resources.
   */
  close(): void;
}

/**
 * A readable buffer that one reader at a time can lock. The container readers
 * need this, since each chunk is served only once. Extend `SyncChunkSource` to
 * get the locking, rather than writing it yourself.
 */
export interface ISyncLockableStreamReadableBuffer
  extends ISyncStreamReadableBuffer {
  /**
   * Locks this source for one reader.
   * @returns A function that unlocks it. Calling it again must do nothing, even
   * if another reader has locked the source since.
   * @throws Error when the source is already locked.
   */
  lock(): () => void;
}

/**
 * Interface describing a writable buffer backed by a synchronous stream-like sink.
 * This provides sequential writing capabilities.
 */
export interface ISyncStreamWritableBuffer {
  /**
   * Writes bytes to the stream.
   *
   * `data` is only borrowed for the duration of the call: implementations must
   * copy anything they keep (or pass downstream) before returning, and callers
   * may reuse or mutate `data` as soon as the call returns.
   */
  writeBytes(data: Uint8Array): void;

  /**
   * Writes a slice of bytes to the stream without requiring a subarray view.
   * Follows the same ownership contract as `writeBytes`.
   */
  writeBytesFrom(data: Uint8Array, offset: number, length: number): void;

  /**
   * Closes the stream and releases any held resources.
   */
  close(): void;
}
