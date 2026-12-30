import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { PrimitiveType } from "./primitive_type.ts";
import type { JSONType } from "../type.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";

/**
 * Int type (32-bit).
 */
export class IntType extends PrimitiveType<number> {
  /** Creates a new int type. */
  constructor(validate = true) {
    super(validate);
  }

  /** Checks if the value is a valid 32-bit integer. */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    const isValid = typeof value === "number" && Number.isInteger(value) &&
      value >= -2147483648 && value <= 2147483647;
    if (!isValid && errorHook) {
      errorHook(path.slice(), value, this);
    }
    return isValid;
  }

  /** Reads a 32-bit integer from the tap. */
  public override async read(tap: ReadableTapLike): Promise<number> {
    return await tap.readInt();
  }

  /** Writes a 32-bit integer to the tap without validation. */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: number,
  ): Promise<void> {
    await tap.writeInt(value);
  }

  /** Skips a 32-bit integer in the tap. */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    await tap.skipInt();
  }

  /**
   * Compares two int values.
   */
  public override compare(val1: number, val2: number): number {
    return val1 < val2 ? -1 : val1 > val2 ? 1 : 0;
  }

  /**
   * Generates a random int value.
   */
  public override random(): number {
    return Math.floor(Math.random() * 1000);
  }

  /** Encodes an int default. An Avro int has no -0, so -0 is written as 0. */
  public override defaultToJSON(value: number): JSONType {
    return value === 0 ? 0 : value;
  }

  /** Returns the JSON schema representation for int type. */
  public override toJSON(): JSONType {
    return "int";
  }

  /** Matches two 32-bit integers in the taps. */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    return await tap1.matchInt(tap2);
  }

  /** Reads a 32-bit integer synchronously from the tap. */
  public override readSync(tap: SyncReadableTapLike): number {
    return tap.readInt();
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: number,
  ): void {
    // Only an int32 survives `| 0` unchanged.
    if (typeof value !== "number" || (value | 0) !== value) {
      throwInvalidError([], value, this);
    }
    tap.writeInt(value);
  }

  /** Writes a 32-bit integer synchronously to the tap without validation. */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: number,
  ): void {
    tap.writeInt(value);
  }

  /** Skips a 32-bit integer synchronously in the tap. */
  public override skipSync(tap: SyncReadableTapLike): void {
    tap.skipInt();
  }

  /** Matches two 32-bit integers synchronously in the taps. */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    return tap1.matchInt(tap2);
  }
}
