import type { ISyncLockableStreamReadableBuffer } from "./streams_sync.ts";

/**
 * Base class for data that `SyncAvroReader.fromStream` reads chunk by chunk.
 * Extend it and implement `readNext` and `close`. It provides the lock that
 * keeps two readers from sharing one source.
 *
 * This is the synchronous port of `ChunkSource`; keep the two in step.
 */
export abstract class SyncChunkSource
  implements ISyncLockableStreamReadableBuffer {
  #locked = false;

  /**
   * Reads the next chunk, or `undefined` at the end. The chunk only has to stay
   * unchanged until the next call, so one buffer may be reused for every chunk.
   */
  abstract readNext(): Uint8Array | undefined;

  /** Closes the source and releases what it holds. */
  abstract close(): void;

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
