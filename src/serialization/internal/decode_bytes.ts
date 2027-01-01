import { DirectSyncReadableTap } from "../direct_tap_sync.ts";
import type { SyncReadableTapLike } from "../tap_sync.ts";
import { checkIsUint8Array } from "./check_is_uint8_array.ts";

/** Reads one value of a schema, as types and resolvers do. */
export interface ValueReader<T> {
  /** Reads the next value from `tap`. */
  readSync(tap: SyncReadableTapLike): T;
}

/**
 * Reads the one value that `bytes` holds, without copying them.
 * @throws Error when bytes are missing, or left over after the value.
 * @throws TypeError when `bytes` is not a `Uint8Array`.
 */
export function decodeBytes<T>(reader: ValueReader<T>, bytes: Uint8Array): T {
  checkIsUint8Array(bytes, "The bytes to read");
  // For a Node.js Buffer, values would be Buffers too. Callers may copy a value
  // with `slice()`, which does not copy a Buffer.
  const plain = bytes.constructor === Uint8Array
    ? bytes
    : new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.length);
  const tap = new DirectSyncReadableTap(plain);
  const value = reader.readSync(tap);
  if (tap.pos !== bytes.length) {
    throw new Error("Extra data after value");
  }
  return value;
}
