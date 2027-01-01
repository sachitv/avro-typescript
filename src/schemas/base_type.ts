import { isWriterLogicalType } from "./logical/writer_logical_type.ts";
import type { ReadableTapLike } from "../serialization/tap.ts";
import type { SyncReadableTapLike } from "../serialization/tap_sync.ts";
import { DirectSyncReadableTap } from "../serialization/direct_tap_sync.ts";
import { Type } from "./type.ts";
import { Resolver } from "./resolver.ts";
import { safeStringify } from "./json.ts";
import type { RecordResolverCache } from "./complex/record_resolver_cache.ts";
import {
  createWriterUnionResolver,
  isWriterUnion,
} from "./complex/writer_union_resolver.ts";

/**
 * A callback function invoked when a validation error occurs.
 * @param path - The path to the invalid value in the schema.
 * @param invalidValue - The value that failed validation.
 * @param schemaType - The schema type that the value was validated against.
 */
export type ErrorHook = (
  path: string[],
  invalidValue: unknown,
  schemaType: Type,
) => void;

/**
 * Options for the `isValid` method.
 * @property {ErrorHook} [errorHook] - Optional callback to handle validation errors.
 */
export type IsValidOptions = { errorHook?: ErrorHook };

/**
 * Base implementation of Type<T> providing common serialization operations.
 * Subclasses must implement the remaining abstract methods.
 */
export abstract class BaseType<T = unknown> extends Type<T> {
  /** Creates a new BaseType instance. */
  protected constructor(validate = true) {
    super(validate);
  }

  /**
   * Deserializes an ArrayBuffer into a value using the schema. The bytes are
   * already in memory, so this reads them synchronously: waiting for each field
   * would only make it slower.
   *
   * Array items that take no bytes, such as nulls, can make at most 10 million
   * values, as a wrong count could otherwise use up all memory.
   * @param buffer The ArrayBuffer to deserialize.
   * @returns The deserialized value.
   */
  public async fromBuffer(buffer: ArrayBuffer): Promise<T> {
    return await this.fromSyncBuffer(buffer);
  }

  /**
   * Validates if a value conforms to the schema.
   * @param value The value to validate.
   * @param opts Optional validation options.
   * @returns True if valid, false otherwise.
   */
  public isValid(value: unknown, opts?: IsValidOptions): boolean {
    return this.check(value, opts?.errorHook, []);
  }

  /**
   * Creates a resolver for schema evolution from a writer type to this reader type.
   * @param writerType The writer schema type.
   * @param resolvers The resolvers made so far, when this is part of another one.
   * @returns A resolver for reading the writer type as this type.
   */
  public createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver {
    if (isWriterUnion(writerType)) {
      return createWriterUnionResolver(this, writerType, resolvers);
    }
    if (isWriterLogicalType(writerType)) {
      // The data is the same as without the logical type.
      return this.createResolver(writerType.getUnderlyingType(), resolvers);
    }
    if (this.constructor === writerType.constructor) {
      return new class extends Resolver {
        async read(tap: ReadableTapLike) {
          return await this.readerType.read(tap);
        }

        readSync(tap: SyncReadableTapLike) {
          return this.readerType.readSync(tap);
        }
      }(this);
    } else {
      throw new Error(
        `Schema evolution not supported from writer type: ${
          safeStringify(writerType.toJSON())
        } to reader type: ${safeStringify(this.toJSON())}`,
      );
    }
  }

  /**
   * Deserializes an ArrayBuffer into a value synchronously using the schema.
   *
   * Array items that take no bytes, such as nulls, can make at most 10 million
   * values, as a wrong count could otherwise use up all memory.
   * @param buffer The ArrayBuffer to deserialize.
   * @returns The deserialized value.
   */
  public fromSyncBuffer(buffer: ArrayBuffer): T {
    const tap = new DirectSyncReadableTap(new Uint8Array(buffer));
    const value = this.readSync(tap);
    if (tap.pos !== buffer.byteLength) {
      throw new Error("Extra data after value");
    }
    return value;
  }
}
