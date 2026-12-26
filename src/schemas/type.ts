import {
  type ReadableTapLike,
  WritableTap,
  type WritableTapLike,
} from "../serialization/tap.ts";
import {
  type SyncReadableTapLike,
  SyncWritableTap,
  type SyncWritableTapLike,
} from "../serialization/tap_sync.ts";
import { CountingWritableTap } from "../serialization/counting_writable_tap.ts";
import { SyncCountingWritableTap } from "../serialization/counting_writable_tap_sync.ts";
import type { Resolver } from "./resolver.ts";
import type { SchemaJSONScope } from "./schema_json_scope.ts";
import { type ErrorHook, throwInvalidError } from "./error.ts";

/**
 * Options for validation, including an optional error hook.
 */
export type IsValidOptions = { errorHook?: ErrorHook };

type InnerJSONType = (string | Record<string, unknown>)[];

/**
 * Represents a JSON value used in Avro schema definitions.
 */
export type JSONType =
  | string
  | number
  | boolean
  | null
  | { [key: string]: JSONType }
  | JSONType[];

/**
 * Pure abstract base class for all Avro schema types.
 * Provides the common interface for serialization, deserialization, validation, and cloning.
 *
 * A subclass that overrides an async method (such as `read`) must override its
 * sync counterpart (`readSync`) in the same class, and the other way around.
 * Async calls may do their work synchronously, so both have to handle the same
 * bytes. Creating a type throws a TypeError if one of its classes overrides only
 * one of them. Overrides set as class fields, or added to the class later, are
 * not checked.
 */
export abstract class Type<T = unknown> {
  /** Controls whether write operations validate values before serialization. */
  protected readonly validateWrites: boolean;

  /** Creates a new Type instance. */
  protected constructor(validate = true) {
    this.validateWrites = validate;
    checkOverridesInPairs(new.target.prototype);
  }

  /**
   * Serializes a value into an ArrayBuffer using the schema.
   * @param value The value to serialize.
   * @returns The serialized ArrayBuffer.
   */
  public async toBuffer(value: T): Promise<ArrayBuffer> {
    if (this.validateWrites) {
      this.check(value, throwInvalidError, []);
    }
    const sizeHint = this.byteLength(value);
    if (sizeHint !== undefined) {
      const buffer = new ArrayBuffer(assertValidSize(sizeHint));
      const tap = new WritableTap(buffer);
      await this.writeUnchecked(tap, value);
      return buffer;
    }
    const countingTap = new CountingWritableTap();
    await this.writeUnchecked(countingTap, value);
    const buffer = new ArrayBuffer(countingTap.getPos());
    const tap = new WritableTap(buffer);
    await this.writeUnchecked(tap, value);
    return buffer;
  }

  /**
   * Deserializes an ArrayBuffer into a value using the schema.
   * @param buffer The ArrayBuffer to deserialize.
   * @returns The deserialized value.
   */
  public abstract fromBuffer(buffer: ArrayBuffer): Promise<T>;

  /**
   * Validates if a value conforms to the schema.
   * @param value The value to validate.
   * @param opts Optional validation options.
   * @returns True if valid, false otherwise.
   */
  public abstract isValid(value: unknown, opts?: IsValidOptions): boolean;

  /**
   * Creates a deep clone of the value.
   * @param value The value to clone.
   * @returns The cloned value.
   */
  public abstract cloneFromValue(value: unknown): T;

  /**
   * Encodes a value of this type as a field default in schema JSON, the
   * inverse of how {@link cloneFromValue} reads a default from JSON. Values
   * that are already JSON are returned as they are; types whose values are
   * not (such as `long`, `bytes`, or `map`) override this.
   * The value must already have been validated and cloned by
   * {@link cloneFromValue}; record fields enforce this before storing defaults.
   * @param value The validated runtime default to encode.
   * @returns The value's JSON encoding.
   * @internal Used by schema serialization, not an input-validation API.
   * @throws Error when JSON cannot represent the value exactly.
   */
  public defaultToJSON(value: T): JSONType {
    return value as JSONType;
  }

  /**
   * Reads a field default given in schema JSON into a value that
   * {@link cloneFromValue} accepts: the inverse of {@link defaultToJSON}.
   * Most types accept their JSON form as it is (a `long` from a number,
   * `bytes` from a string) and return the value unchanged; logical types,
   * and the types that can contain them, override this.
   * @param value The default as given in the schema.
   * @returns The default with every logical value in its runtime form.
   * @internal Used before cloneFromValue validates a record field default.
   */
  public defaultFromJSON(value: unknown): unknown {
    return value;
  }

  /**
   * Creates a resolver for schema evolution from a writer type to this reader type.
   * @param writerType The writer schema type.
   * @returns A resolver for reading the writer type as this type.
   */
  public abstract createResolver(writerType: Type): Resolver;

  /**
   * Writes a value to the tap. Must be implemented by subclasses.
   * @param tap The tap to write to.
   * @param value The value to write.
   */
  public async write(tap: WritableTapLike, value: T): Promise<void> {
    if (this.validateWrites) {
      this.check(value, throwInvalidError, []);
    }
    await this.writeUnchecked(tap, value);
  }

  /**
   * Writes a value to the tap without performing runtime validation.
   *
   * This is used to implement `createType(schema, { validate: false })`
   * efficiently and recursively. The default implementation delegates to
   * {@link write}.
   */
  public abstract writeUnchecked(
    tap: WritableTapLike,
    value: T,
  ): Promise<void>;

  /**
   * Reads a value from the tap. Must be implemented by subclasses.
   * @param tap The tap to read from.
   * @returns The read value.
   */
  public abstract read(tap: ReadableTapLike): Promise<T>;

  /**
   * Skips a value in the tap. Must be implemented by subclasses.
   * @param tap The tap to skip from.
   */
  public abstract skip(tap: ReadableTapLike): Promise<void>;

  /**
   * Checks if a value is valid according to the schema. Must be implemented by subclasses.
   * @param value The value to check.
   * @param errorHook Optional error callback.
   * @param path Current path in the schema for error reporting.
   * @returns True if valid.
   */
  public abstract check(
    value: unknown,
    errorHook?: ErrorHook,
    path?: string[],
  ): boolean;

  /**
   * Compares two values. Must be implemented by subclasses.
   * @param val1 First value.
   * @param val2 Second value.
   * @returns -1 if val1 < val2, 0 if equal, 1 if val1 > val2.
   */
  public abstract compare(val1: T, val2: T): number;

  /**
   * Generates a random value. Must be implemented by subclasses.
   * @returns A random value of this type.
   */
  public abstract random(): T;

  /**
   * Returns the JSON schema representation.
   * @returns The JSON representation as JSONType.
   */
  public abstract toJSON(): JSONType;

  /**
   * Returns the JSON schema of this type as part of an enclosing schema.
   *
   * Types with children override this and pass `scope` to their children, so
   * named types are defined once and then referred to by name (see
   * `schema_json_scope.ts`); their `toJSON()` starts a new scope. Types
   * without children keep this default, which is their `toJSON()`.
   *
   * This is library-internal: the built-in types with children override it,
   * and `SchemaJSONScope` is not exported. A custom subclass with child types
   * can only override `toJSON()`, which gives its children a fresh scope: a
   * named type used both inside and outside it is written in full twice, and
   * a record that contains it and is contained by it recurses without end.
   *
   * @internal Called by types on their children; use `toJSON()` instead.
   * @param _scope The scope of the schema being written.
   * @returns The JSON representation as JSONType.
   */
  public schemaJSON(_scope: SchemaJSONScope): JSONType {
    return this.toJSON();
  }

  /**
   * Compares two encoded buffers. Must be implemented by subclasses.
   * @param tap1 The first tap.
   * @param tap2 The second tap.
   * @returns -1 if tap1 < tap2, 0 if equal, 1 if tap1 > tap2.
   */
  public abstract match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number>;

  /**
   * Serializes a value into an ArrayBuffer synchronously using the schema.
   * @param value The value to serialize.
   * @returns The serialized ArrayBuffer.
   */
  public toSyncBuffer(value: T): ArrayBuffer {
    if (this.validateWrites) {
      this.check(value, throwInvalidError, []);
    }
    const sizeHint = this.byteLength(value);
    if (sizeHint !== undefined) {
      const buffer = new ArrayBuffer(assertValidSize(sizeHint));
      const tap = new SyncWritableTap(buffer);
      this.writeSyncUnchecked(tap, value);
      return buffer;
    }
    const countingTap = new SyncCountingWritableTap();
    this.writeSyncUnchecked(countingTap, value);
    const buffer = new ArrayBuffer(countingTap.getPos());
    const tap = new SyncWritableTap(buffer);
    this.writeSyncUnchecked(tap, value);
    return buffer;
  }

  /**
   * Deserializes an ArrayBuffer into a value synchronously using the schema.
   * @param buffer The ArrayBuffer to deserialize.
   * @returns The deserialized value.
   */
  public abstract fromSyncBuffer(buffer: ArrayBuffer): T;

  /**
   * Writes a value to the sync tap. Must be implemented by subclasses.
   * @param tap The sync tap to write to.
   * @param value The value to write.
   */
  public writeSync(tap: SyncWritableTapLike, value: T): void {
    if (this.validateWrites) {
      this.check(value, throwInvalidError, []);
    }
    this.writeSyncUnchecked(tap, value);
  }

  /**
   * Writes a value to the sync tap without performing runtime validation.
   *
   * The default implementation delegates to {@link writeSync}.
   */
  public abstract writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: T,
  ): void;

  /**
   * Reads a value from the sync tap. Must be implemented by subclasses.
   * @param tap The sync tap to read from.
   * @returns The read value.
   */
  public abstract readSync(tap: SyncReadableTapLike): T;

  /**
   * Skips a value in the sync tap. Must be implemented by subclasses.
   * @param tap The sync tap to skip from.
   */
  public abstract skipSync(tap: SyncReadableTapLike): void;

  /**
   * Compares two encoded buffers synchronously. Must be implemented by subclasses.
   * @param tap1 The first sync tap.
   * @param tap2 The second sync tap.
   * @returns -1 if tap1 < tap2, 0 if equal, 1 if tap1 > tap2.
   */
  public abstract matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number;

  /**
   * Returns the encoded byte length for the value when it is cheap to compute.
   * Override in types with fixed or easily derived sizes to skip counting taps.
   */
  protected byteLength(_value: T): number | undefined {
    return undefined;
  }
}

/** The async and sync methods that have to agree on the encoding. */
const METHOD_PAIRS = [
  ["read", "readSync"],
  ["write", "writeSync"],
  ["writeUnchecked", "writeSyncUnchecked"],
  ["skip", "skipSync"],
  ["match", "matchSync"],
];

/** Classes that passed the check below, which only has to run once for each. */
const checkedPrototypes = new WeakSet<object>();

/**
 * Checks that every class of a type defines both methods of a pair or neither.
 * Methods set as class fields are not seen, as they do not exist yet when a
 * type's constructor runs.
 */
function checkOverridesInPairs(prototype: object): void {
  if (checkedPrototypes.has(prototype)) {
    return;
  }
  for (
    let owner = prototype;
    owner !== null;
    owner = Object.getPrototypeOf(owner)
  ) {
    for (const pair of METHOD_PAIRS) {
      const overridden = pair.filter((method) => Object.hasOwn(owner, method));
      if (overridden.length === 1) {
        const missing = pair.find((method) => method !== overridden[0]);
        const name = owner.constructor.name || "An anonymous class";
        throw new TypeError(
          `${name} overrides ${overridden[0]} but not ${missing}. ` +
            "Override both in the same class, or they may not handle the same bytes.",
        );
      }
    }
  }
  checkedPrototypes.add(prototype);
}

function assertValidSize(size: number): number {
  if (!Number.isFinite(size) || !Number.isInteger(size) || size < 0) {
    throw new RangeError(`Invalid byte length: ${size}`);
  }
  return size;
}
