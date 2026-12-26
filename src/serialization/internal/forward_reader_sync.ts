/**
 * Reads a container file forward from a chunk source, for the container core's
 * parsers to work on.
 *
 * Reading a container file never goes back: the header comes first, then each
 * block in order, and a block's bytes are not needed once it is decoded. So a
 * reader only has to hold the current block and whatever part of the next
 * chunk has already arrived. `SyncForwardReader` pulls whole chunks from an
 * {@link ISyncStreamReadableBuffer} until the caller has the bytes it asked for,
 * and drops them once consumed.
 *
 * It never guesses how much to read and never reads past what it needs by more
 * than the chunk it is in: the source decides chunk sizes, and the end of the
 * source is reported as {@link SyncForwardReader.ensure} returning `false`, not as
 * an error. There is no size limit here; callers bound what they ask for (the
 * parsers check block lengths against `maxBlockBytes` before asking).
 *
 * The unconsumed bytes are in at most two places: a buffer the reader owns,
 * then the rest of the newest chunk. A range inside that chunk is returned as a
 * view with no copy. Bytes that are still needed when another chunk has to be
 * read are copied to the owned buffer first, because a source may reuse one
 * buffer for all its chunks. Only the bytes asked for are copied, so a block
 * that spans chunks is copied once and the block after it can still be a view.
 *
 * This is the synchronous port of `ForwardReader` in `forward_reader.ts`; keep
 * the two in step.
 *
 * @module
 */

import type { ISyncStreamReadableBuffer } from "../streams/streams_sync.ts";
import { isUint8Array } from "./is_uint8_array.ts";

const EMPTY = new Uint8Array(0);

/**
 * Most bytes reserved on the strength of the requested length alone, since a
 * truncated file may claim more than it has. A larger range starts here, and its
 * buffer then doubles as bytes arrive, so up to half of it may still be unused.
 */
const MAX_RESERVED_BYTES = 1024 * 1024;

/** Sources a reader is using; weak, so an abandoned one can be collected. */
const LOCKED_SOURCES = new WeakSet<ISyncStreamReadableBuffer>();

/** Reads a chunk source forward, holding only the bytes not yet consumed. */
export class SyncForwardReader {
  /** Dropped once unlocked, so a finished reader does not keep it alive. */
  #source: ISyncStreamReadableBuffer | undefined;
  /** Bytes kept from earlier chunks: `#owned[#ownedStart, #ownedEnd)`. */
  #owned: Uint8Array = EMPTY;
  #ownedStart = 0;
  #ownedEnd = 0;
  /** Bytes asked for when `#owned` was made too small to hold them all. */
  #wanted = 0;
  /** The newest chunk, unconsumed from `#chunkStart`; follows `#owned`. */
  #chunk: Uint8Array = EMPTY;
  #chunkStart = 0;
  #offset = 0;
  #eof = false;
  #reading = false;
  /** Calls to {@link SyncForwardReader.hold} that have not finished. */
  #holds = 0;
  #released = false;

  /**
   * Creates a reader positioned at the start of `source`, and locks `source`
   * until {@link SyncForwardReader.releaseLock}, since each chunk is served only once.
   * The caller keeps ownership of `source` and closes it, but must not read
   * from it while it is locked.
   * @param source The chunk source to read.
   * @throws Error when `source` is locked by another reader.
   */
  constructor(source: ISyncStreamReadableBuffer) {
    if (LOCKED_SOURCES.has(source)) {
      throw new Error(
        "This source is locked by another reader; each chunk can be read only once",
      );
    }
    LOCKED_SOURCES.add(source);
    this.#source = source;
  }

  /** Source offset of the first unconsumed byte. */
  get offset(): number {
    return this.#offset;
  }

  /** Number of bytes read from the source and not yet consumed. */
  get length(): number {
    return this.#ownedEnd - this.#ownedStart +
      this.#chunk.length - this.#chunkStart;
  }

  /**
   * Reads chunks until at least `minLength` bytes are unconsumed, or the source
   * ends. Once the source has ended, later calls do not read from it again.
   *
   * @param minLength Unconsumed bytes the caller needs; a non-negative integer.
   * @returns `true` when `minLength` bytes are available, `false` when the
   * source ended first (whatever it had is still available).
   * @throws RangeError when `minLength` is not a non-negative integer.
   * @throws TypeError when the source returns something other than a
   * `Uint8Array` or `undefined`.
   * @throws Error when called while another `ensure` is still reading; the
   * reader has a single consumer.
   * @throws Error when the lock on the source was released.
   */
  ensure(minLength: number): boolean {
    assertByteCount("ensure", minLength);
    if (this.#reading) {
      throw new Error("SyncForwardReader: ensure called while already reading");
    }
    this.assertNotReleased();
    this.#reading = true;
    try {
      while (this.length < minLength && !this.#eof) {
        // The source may overwrite the chunk once it is asked for another.
        this.#own(this.length, minLength);
        const chunk = this.#source!.readNext();
        if (chunk !== undefined) {
          assertChunk(chunk);
        }
        this.assertNotReleased();
        if (chunk === undefined) {
          this.#eof = true;
        } else {
          this.#chunk = chunk;
          this.#chunkStart = 0;
        }
      }
      return this.length >= minLength;
    } finally {
      this.#reading = false;
      this.#unlockIfReleased();
    }
  }

  /**
   * Calls `use`, which works on bytes from {@link SyncForwardReader.peek}. The
   * source stays locked until it finishes, even if the lock is released
   * meanwhile, so that no other reader can overwrite those bytes.
   *
   * @throws Error when the lock on the source was released, before `use` or
   * during it; this replaces whatever `use` returned or threw.
   */
  hold<T>(use: () => T): T {
    this.assertNotReleased();
    this.#holds++;
    try {
      return use();
    } finally {
      this.#holds--;
      this.#unlockIfReleased();
      this.assertNotReleased();
    }
  }

  /**
   * Returns the first `length` unconsumed bytes as one contiguous array: a view
   * of the newest chunk when they all lie in it, otherwise of the reader's own
   * buffer. The bytes are valid until the next {@link SyncForwardReader.ensure}
   * that reads from the source, which may overwrite the chunk they are in.
   *
   * @param length Bytes to return: a non-negative integer, at most
   * {@link SyncForwardReader.length}.
   * @throws RangeError when `length` is not a non-negative integer or is more
   * than is unconsumed.
   * @throws Error when the lock on the source was released.
   */
  peek(length: number): Uint8Array {
    assertByteCount("peek", length);
    // It may have been released since the `ensure` that read these bytes.
    this.assertNotReleased();
    if (length > this.length) {
      throw new RangeError(
        `peek(${length}) outside the ${this.length} unconsumed bytes`,
      );
    }
    if (this.#ownedStart === this.#ownedEnd) {
      return this.#chunk.subarray(this.#chunkStart, this.#chunkStart + length);
    }
    if (length > this.#ownedEnd - this.#ownedStart) {
      this.#own(length, length);
    }
    return this.#owned.subarray(this.#ownedStart, this.#ownedStart + length);
  }

  /**
   * Drops the first `length` unconsumed bytes.
   * @param length Bytes to consume: a non-negative integer, at most
   * {@link SyncForwardReader.length}.
   * @throws RangeError when `length` is not a non-negative integer or is more
   * than is unconsumed.
   */
  consume(length: number): void {
    assertByteCount("consume", length);
    if (length > this.length) {
      throw new RangeError(
        `consume(${length}) outside the ${this.length} unconsumed bytes`,
      );
    }
    this.#offset += length;
    const owned = this.#ownedEnd - this.#ownedStart;
    if (length < owned) {
      this.#ownedStart += length;
      return;
    }
    this.#dropOwned();
    this.#advanceChunk(length - owned);
  }

  /**
   * Gives up the source, so that another reader can be created for it. This
   * reader cannot read any more, and drops the bytes it has not consumed, so
   * the source must be back at its start before a file is read from it again.
   *
   * A read or {@link SyncForwardReader.hold} in progress fails, and the source is
   * unlocked once it has finished. Releasing again does nothing.
   */
  releaseLock(): void {
    if (this.#released) {
      return;
    }
    this.#released = true;
    // The next reader may make the source overwrite these bytes.
    this.#dropOwned();
    this.#chunk = EMPTY;
    this.#chunkStart = 0;
    this.#unlockIfReleased();
  }

  /**
   * Unlocks a released source once nothing is using it. Nothing can start using
   * it after that, so this cannot remove a later reader's lock.
   */
  #unlockIfReleased(): void {
    if (this.#released && !this.#reading && this.#holds === 0) {
      LOCKED_SOURCES.delete(this.#source!);
      this.#source = undefined;
    }
  }

  /** Throws the closed-reader error once the lock has been released. */
  assertNotReleased(): void {
    if (this.#released) {
      throw new Error("This reader was closed and cannot read any more");
    }
  }

  /** Forgets the owned bytes; views of their buffer stay valid. */
  #dropOwned(): void {
    this.#owned = EMPTY;
    this.#ownedStart = 0;
    this.#ownedEnd = 0;
    this.#wanted = 0;
  }

  /**
   * Moves bytes from the chunk to the owned buffer until it holds the first
   * `length` unconsumed bytes.
   * @param length Bytes to hold, at most {@link SyncForwardReader.length}.
   * @param expected Bytes the caller will need there, to size a new buffer.
   */
  #own(length: number, expected: number): void {
    const held = this.#ownedEnd - this.#ownedStart;
    const missing = length - held;
    if (missing === 0) {
      return;
    }
    if (this.#ownedEnd + missing > this.#owned.length) {
      this.#grow(length, expected);
    }
    this.#owned.set(
      this.#chunk.subarray(this.#chunkStart, this.#chunkStart + missing),
      this.#ownedEnd,
    );
    this.#ownedEnd += missing;
    this.#advanceChunk(missing);
  }

  /**
   * Moves the owned bytes to the start of a larger buffer.
   * @param length Bytes the buffer must hold now.
   * @param expected Bytes the caller will need in it, if they arrive.
   */
  #grow(length: number, expected: number): void {
    const held = this.#ownedEnd - this.#ownedStart;
    // Doubling keeps many small extensions linear.
    let size = Math.max(
      length,
      2 * held,
      Math.min(expected, MAX_RESERVED_BYTES),
    );
    if (size < expected) {
      this.#wanted = expected;
    } else if (length <= this.#wanted && this.#wanted <= size) {
      // The last step to a range already asked for, so it can be exact. Only
      // once: extending the range after that needs room to grow again.
      size = this.#wanted;
      this.#wanted = 0;
    }
    const grown = new Uint8Array(size);
    grown.set(this.#owned.subarray(this.#ownedStart, this.#ownedEnd));
    this.#owned = grown;
    this.#ownedStart = 0;
    this.#ownedEnd = held;
  }

  /** Moves past `length` bytes of the chunk, letting go of a finished one. */
  #advanceChunk(length: number): void {
    this.#chunkStart += length;
    if (this.#chunkStart === this.#chunk.length) {
      this.#chunk = EMPTY;
      this.#chunkStart = 0;
    }
  }
}

/** Throws unless `count` is a non-negative integer number of bytes. */
function assertByteCount(method: string, count: number): void {
  if (!Number.isInteger(count) || count < 0) {
    throw new RangeError(
      `${method}(${count}): expected a non-negative integer byte count`,
    );
  }
}

/** Throws unless a source returned bytes, which untyped sources may not. */
function assertChunk(chunk: unknown): void {
  if (!isUint8Array(chunk)) {
    throw new TypeError(
      `Expected Uint8Array chunks, got ${
        Object.prototype.toString.call(chunk)
      }`,
    );
  }
}
