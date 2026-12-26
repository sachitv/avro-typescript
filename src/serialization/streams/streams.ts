/**
 * Data that is read one chunk at a time, in order, such as a ReadableStream.
 * Unlike an `IReadableBuffer`, it cannot be read at an offset.
 */
export interface IChunkSource {
  /**
   * Reads the next chunk of data.
   *
   * The chunk only has to stay unchanged until the next call, so an
   * implementation may reuse one buffer for every chunk.
   *
   * @returns A Promise that resolves to the next Uint8Array chunk, or undefined at the end.
   */
  readNext(): Promise<Uint8Array | undefined>;

  /**
   * Closes the source and releases what it holds.
   */
  close(): Promise<void>;
}

/**
 * A chunk source that one reader at a time can lock. The container readers
 * need this, since each chunk is served only once. Extend `ChunkSource` to get
 * the locking, rather than writing it yourself.
 */
export interface ILockableChunkSource extends IChunkSource {
  /**
   * Locks this source for one reader.
   * @returns A function that unlocks it. Calling it again must do nothing, even
   * if another reader has locked the source since.
   * @throws Error when the source is already locked.
   */
  lock(): () => void;
}

/**
 * Takes bytes one chunk at a time, in order, such as a WritableStream.
 */
export interface IChunkSink {
  /**
   * Writes bytes to the sink.
   *
   * Follows the same ownership contract as `IWritableBuffer.appendBytes`: the
   * caller must not mutate `data` until the returned promise settles, and
   * implementations must copy anything they keep (or pass downstream) beyond
   * that point.
   */
  writeBytes(data: Uint8Array): Promise<void>;

  /**
   * Closes the sink.
   */
  close(): Promise<void>;
}
