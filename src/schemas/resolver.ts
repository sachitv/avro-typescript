import type { ReadableTapLike } from "../serialization/tap.ts";
import type { SyncReadableTapLike } from "../serialization/tap_sync.ts";
import { decodeBytes } from "../serialization/internal/decode_bytes.ts";
import type { Type } from "./type.ts";

/**
 * Base resolver for schema evolution, allowing reading data written with one schema
 * using a different but compatible reader schema.
 */
/**
 * Abstract base class for schema resolvers.
 * Resolvers handle reading data written by a writer schema into a reader schema,
 * potentially performing conversions or handling evolution.
 */
export abstract class Resolver<T = unknown> {
  /** The type used for reading. */
  protected readerType: Type<T>;

  /**
   * Creates a new Resolver.
   * @param readerType The reader schema type.
   */
  constructor(readerType: Type<T>) {
    this.readerType = readerType;
  }

  /**
   * Reads a value from the tap using the resolution logic.
   * @param tap The tap to read from.
   */
  public abstract read(tap: ReadableTapLike): Promise<T>;

  /**
   * Reads a value from the sync tap using the resolution logic.
   * @param tap The sync tap to read from.
   */
  public abstract readSync(tap: SyncReadableTapLike): T;

  /**
   * Reads a value that was written with the writer's schema from a byte array.
   * This is the fastest way to do so for data in memory. It works like
   * {@link Type.fromBytes}: the array may be a view of part of a larger buffer,
   * and `bytes` and `fixed` values are views of it, so do not change it while
   * they are in use, or copy them with `slice()` first.
   * @param bytes The bytes of exactly one value.
   * @returns The value, as the reader's schema has it.
   * @throws Error when bytes are missing, or left over after the value.
   * @throws TypeError when `bytes` is not a `Uint8Array`.
   */
  public fromBytes(bytes: Uint8Array): T {
    return decodeBytes(this, bytes);
  }
}
