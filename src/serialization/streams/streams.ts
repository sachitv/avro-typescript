/**
 * Interface describing a readable buffer backed by a ReadableStream.
 * This provides sequential reading capabilities.
 */
export interface IStreamReadableBuffer {
  /**
   * Reads the next chunk of data from the stream.
   *
   * The chunk only has to stay unchanged until the next call, so an
   * implementation may reuse one buffer for every chunk.
   *
   * @returns A Promise that resolves to the next Uint8Array chunk, or undefined if the stream is exhausted.
   */
  readNext(): Promise<Uint8Array | undefined>;

  /**
   * Closes the stream and releases the reader lock.
   */
  close(): Promise<void>;
}

/**
 * A readable buffer that one reader at a time can lock. The container readers
 * need this, since each chunk is served only once. Extend `ChunkSource` to get
 * the locking, rather than writing it yourself.
 */
export interface ILockableStreamReadableBuffer extends IStreamReadableBuffer {
  /**
   * Locks this source for one reader.
   * @returns A function that unlocks it. Calling it again must do nothing, even
   * if another reader has locked the source since.
   * @throws Error when the source is already locked.
   */
  lock(): () => void;
}

/**
 * Interface describing a writable buffer backed by a WritableStream.
 * This provides sequential writing capabilities.
 */
export interface IStreamWritableBuffer {
  /**
   * Writes bytes to the stream.
   *
   * Follows the same ownership contract as `IWritableBuffer.appendBytes`: the
   * caller must not mutate `data` until the returned promise settles, and
   * implementations must copy anything they keep (or pass downstream) beyond
   * that point.
   */
  writeBytes(data: Uint8Array): Promise<void>;

  /**
   * Closes the stream.
   */
  close(): Promise<void>;
}
