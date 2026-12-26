/**
 * Interfaces for reading and writing chunks synchronously.
 */

/**
 * Data that is read one chunk at a time, in order, without async calls.
 * Unlike an `ISyncReadable`, it cannot be read at an offset.
 */
export interface ISyncChunkSource {
  /**
   * Reads the next chunk of data.
   *
   * The chunk only has to stay unchanged until the next call, so an
   * implementation may reuse one buffer for every chunk.
   *
   * Returns undefined at the end.
   */
  readNext(): Uint8Array | undefined;

  /**
   * Closes the source and releases what it holds.
   */
  close(): void;
}

/**
 * A chunk source that one reader at a time can lock. The container readers
 * need this, since each chunk is served only once. Extend `SyncChunkSource` to
 * get the locking, rather than writing it yourself.
 */
export interface ISyncLockableChunkSource extends ISyncChunkSource {
  /**
   * Locks this source for one reader.
   * @returns A function that unlocks it. Calling it again must do nothing, even
   * if another reader has locked the source since.
   * @throws Error when the source is already locked.
   */
  lock(): () => void;
}

/**
 * Takes bytes one chunk at a time, in order, without async calls.
 */
export interface ISyncChunkSink {
  /**
   * Writes bytes to the sink.
   *
   * `data` is only borrowed for the duration of the call: implementations must
   * copy anything they keep (or pass downstream) before returning, and callers
   * may reuse or mutate `data` as soon as the call returns.
   */
  writeBytes(data: Uint8Array): void;

  /**
   * Writes a slice of bytes to the sink without requiring a subarray view.
   * Follows the same ownership contract as `writeBytes`.
   */
  writeBytesFrom(data: Uint8Array, offset: number, length: number): void;

  /**
   * Closes the sink and releases what it holds.
   */
  close(): void;
}
