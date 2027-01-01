import { bigIntToSafeNumber } from "../../serialization/conversion.ts";
import { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";
import { Resolver } from "../resolver.ts";
import type { JSONType, Type } from "../type.ts";
import { IntType } from "./int_type.ts";
import { LongType } from "./long_type.ts";
import { PrimitiveType } from "./primitive_type.ts";

/** Names the value in the error for a long that is not a safe integer. */
export const SAFE_LONG_CONTEXT = "long";

/**
 * A `long` whose values are numbers instead of bigints. A number is only exact
 * up to `Number.MAX_SAFE_INTEGER`, so reading or writing anything beyond that
 * is an error. The encoded data is that of any other `long`.
 */
export class SafeLongType extends PrimitiveType<number> {
  /** Creates a new long type with numbers as values. */
  constructor(validate = true) {
    super(validate);
  }

  /** Checks if the value is a safe integer. */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    const isValid = Number.isSafeInteger(value);
    if (!isValid && errorHook) {
      errorHook(path.slice(), value, this);
    }
    return isValid;
  }

  /**
   * Reads a long from the tap.
   * @throws RangeError when it is not a safe integer.
   */
  public override async read(tap: ReadableTapLike): Promise<number> {
    return bigIntToSafeNumber(await tap.readLong(), SAFE_LONG_CONTEXT);
  }

  /**
   * Reads a long synchronously from the tap.
   * @throws RangeError when it is not a safe integer.
   */
  public override readSync(tap: SyncReadableTapLike): number {
    return tap.readLength(SAFE_LONG_CONTEXT);
  }

  /**
   * Writes a long to the tap without validation.
   * @throws RangeError when it is not a safe integer, as it could not be read.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: number,
  ): Promise<void> {
    await tap.writeLong(safeLongToBigInt(value));
  }

  /**
   * Writes a long synchronously to the tap without validation.
   * @throws RangeError when it is not a safe integer, as it could not be read.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: number,
  ): void {
    if (tap instanceof DirectSyncWritableTap) {
      tap.writeSafeLong(value);
    } else {
      tap.writeLong(safeLongToBigInt(value));
    }
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: number,
  ): void {
    if (!Number.isSafeInteger(value)) {
      throwInvalidError([], value, this);
    }
    tap.writeSafeLong(value);
  }

  /** Skips a long in the tap. */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    await tap.skipLong();
  }

  /** Skips a long synchronously in the tap. */
  public override skipSync(tap: SyncReadableTapLike): void {
    tap.skipLong();
  }

  /** Compares two values. */
  public override compare(val1: number, val2: number): number {
    return val1 < val2 ? -1 : val1 > val2 ? 1 : 0;
  }

  /** Generates a random value. */
  public override random(): number {
    return Math.floor(Math.random() * 1000);
  }

  /** Clones a value, which can also be a bigint. */
  public override cloneFromValue(value: unknown): number {
    const number = typeof value === "bigint" ? Number(value) : value;
    if (!Number.isSafeInteger(number)) {
      throwInvalidError([], value, this);
    }
    // A long has no -0.
    return number as number + 0;
  }

  /** Creates a resolver for reading what an `int` or any `long` wrote. */
  public override createResolver(writerType: Type): Resolver {
    if (writerType instanceof IntType) {
      return new class extends Resolver {
        public override async read(tap: ReadableTapLike): Promise<number> {
          return await tap.readInt();
        }

        public override readSync(tap: SyncReadableTapLike): number {
          return tap.readInt();
        }
      }(this);
    }
    // The data of a long is the same, whatever its values look like.
    return super.createResolver(
      writerType instanceof LongType ? this : writerType,
    );
  }

  /** Returns the JSON representation of the type. */
  public override toJSON(): JSONType {
    return "long";
  }

  /** Compares two longs in taps. */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    return await tap1.matchLong(tap2);
  }

  /** Compares two longs in taps synchronously. */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    return tap1.matchLong(tap2);
  }
}

/** Converts a value that was not validated, as `writeSafeLong` of the tap does. */
function safeLongToBigInt(value: number): bigint {
  if (!Number.isSafeInteger(value)) {
    throw new RangeError(`Value ${value} is not a safe integer`);
  }
  return BigInt(value);
}

/** Whether data of a type is a `long`, whatever its values look like. */
export function isLong(type: Type): type is LongType | SafeLongType {
  return type instanceof LongType || type instanceof SafeLongType;
}
