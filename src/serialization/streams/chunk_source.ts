import type { ILockableStreamReadableBuffer } from "./streams.ts";

/**
 * Base class for data that `AvroFileParser` reads chunk by chunk. Extend it and
 * implement `readNext` and `close`. It provides the lock that keeps two readers
 * from sharing one source.
 *
 * `SyncChunkSource` is the synchronous port; keep the two in step.
 */
export abstract class ChunkSource implements ILockableStreamReadableBuffer {
  #locked = false;

  /**
   * Reads the next chunk, or `undefined` at the end. The chunk only has to stay
   * unchanged until the next call, so one buffer may be reused for every chunk.
   */
  abstract readNext(): Promise<Uint8Array | undefined>;

  /** Closes the source and releases what it holds. */
  abstract close(): Promise<void>;

  /**
   * Locks this source for one reader, which the readers do themselves.
   * @returns A function that unlocks it. Calling it again does nothing, so a
   * finished reader cannot unlock the next one.
   * @throws Error when the source is already locked.
   */
  lock(): () => void {
    if (this.#locked) {
      throw new Error(
        "This source is locked by another reader; each chunk can be read only once",
      );
    }
    this.#locked = true;
    let held = true;
    return () => {
      if (held) {
        held = false;
        this.#locked = false;
      }
    };
  }
}
