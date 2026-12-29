import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { longToFloat32, shortenFloat32 } from "./float32.ts";
import { FixedSizeBaseType } from "./fixed_size_base_type.ts";
import type { JSONType, Type } from "../type.ts";
import { Resolver } from "../resolver.ts";
import { IntType } from "./int_type.ts";
import { LongType } from "./long_type.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";

/**
 * Float type (32-bit).
 *
 * A JavaScript number has 64 bits. Values that are read, and defaults, are
 * rounded to 32 bits. A number in a value that you made is not changed, also not
 * in a clone, but it is rounded when it is written or compared.
 */
export class FloatType extends FixedSizeBaseType<number> {
  /** Creates a new float type. */
  constructor(validate = true) {
    super(validate);
  }

  /** Checks if the value is a valid float. */
  public check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    const isValid = typeof value === "number";
    if (!isValid && errorHook) {
      errorHook(path.slice(), value, this);
    }
    return isValid;
  }

  /** Reads a float value from the tap. */
  public async read(tap: ReadableTapLike): Promise<number> {
    return await tap.readFloat();
  }

  /** Reads a float value from the sync tap. */
  public readSync(tap: SyncReadableTapLike): number {
    return tap.readFloat();
  }

  /** Writes a float value to the tap without validation. */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: number,
  ): Promise<void> {
    await tap.writeFloat(value);
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: number,
  ): void {
    if (typeof value !== "number") {
      throwInvalidError([], value, this);
    }
    tap.writeFloat(value);
  }

  /** Writes a float value synchronously to the tap without validation. */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: number,
  ): void {
    tap.writeFloat(value);
  }

  /** Skips a float value in the tap. */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    await tap.skipFloat();
  }

  /** Skips a float value synchronously in the tap. */
  public override skipSync(tap: SyncReadableTapLike): void {
    tap.skipFloat();
  }

  /**
   * Gets the size in bytes.
   */
  public sizeBytes(): number {
    return 4; // 4 bytes
  }

  /** Clones a value to a float. */
  public override cloneFromValue(value: unknown): number {
    this.check(value, throwInvalidError, []);
    return value as number;
  }

  /** Reads a default, rounding it to the 32 bits that a float has. */
  public override defaultFromJSON(value: unknown): unknown {
    return typeof value === "number" ? Math.fround(value) : value;
  }

  /**
   * Encodes a float as the shortest JSON number that is read as the same one.
   * @throws Error when the value is NaN or infinite, which JSON cannot
   * represent.
   */
  public override defaultToJSON(value: number): JSONType {
    if (!Number.isFinite(value)) {
      throw new Error(
        `float ${value} is not finite, and JSON has no representation for it.`,
      );
    }
    return shortenFloat32(Math.fround(value));
  }

  /**
   * Compares two float values, as the 32-bit values that they are written as.
   */
  public compare(val1: number, val2: number): number {
    const float1 = Math.fround(val1);
    const float2 = Math.fround(val2);
    return float1 < float2 ? -1 : float1 > float2 ? 1 : 0;
  }

  /**
   * Generates a random float value.
   */
  public random(): number {
    return Math.fround(Math.random() * 1000);
  }

  /** Creates a resolver for schema evolution. */
  public override createResolver(writerType: Type): Resolver {
    if (writerType instanceof IntType) {
      // Float can promote from int (rounded to a 32-bit float)
      return new class extends Resolver {
        public override async read(tap: ReadableTapLike): Promise<number> {
          const intValue = await tap.readInt();
          return Math.fround(intValue);
        }

        public override readSync(tap: SyncReadableTapLike): number {
          const intValue = tap.readInt();
          return Math.fround(intValue);
        }
      }(this);
    } else if (writerType instanceof LongType) {
      // Float can promote from long (64-bit to 32-bit float, lossy)
      return new class extends Resolver {
        public override async read(tap: ReadableTapLike): Promise<number> {
          const longValue = await tap.readLong();
          return longToFloat32(longValue);
        }

        public override readSync(tap: SyncReadableTapLike): number {
          const longValue = tap.readLong();
          return longToFloat32(longValue);
        }
      }(this);
    } else {
      return super.createResolver(writerType);
    }
  }

  /** Returns the JSON representation. */
  public override toJSON(): JSONType {
    return "float";
  }

  /** Matches float values between taps. */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    return await tap1.matchFloat(tap2);
  }

  /** Matches float values between sync taps. */
  public matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    return tap1.matchFloat(tap2);
  }
}
