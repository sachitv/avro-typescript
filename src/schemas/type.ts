import type { RecordResolverCache } from "./complex/record_resolver_cache.ts";
import type { ReadableTapLike, WritableTapLike } from "../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../serialization/tap_sync.ts";
import { DirectSyncReadableTap } from "../serialization/direct_tap_sync.ts";
import { DirectSyncWritableTap } from "../serialization/direct_writable_tap_sync.ts";
import { isUint8Array } from "../serialization/internal/is_uint8_array.ts";
import type { Resolver } from "./resolver.ts";
import type { SchemaJSONScope } from "./schema_json_scope.ts";
import { type ErrorHook, throwInvalidError, ValidationError } from "./error.ts";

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

/** Larger taps are dropped after use, so one big value does not hold memory. */
const MAX_SPARE_CAPACITY = 64 * 1024;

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

  /** Kept between calls that encode, which would often need a new one. */
  #spareTap?: DirectSyncWritableTap;

  /** Creates a new Type instance. */
  protected constructor(validate = true) {
    this.validateWrites = validate;
    checkOverridesInPairs(new.target.prototype);
    // A subclass may check or write values in its own way, and an inherited
    // `writeSyncChecked` would not know about that. Overrides set as class
    // fields do not exist yet at this point, so none can be looked for.
    if (!Object.hasOwn(new.target.prototype, "writeSyncChecked")) {
      this.writeSyncChecked = Type.prototype.writeSyncChecked;
    }
  }

  /**
   * Serializes a value into an ArrayBuffer using the schema. The bytes stay in
   * memory, so this writes them synchronously: waiting for each field would only
   * make it slower.
   * @param value The value to serialize.
   * @returns The serialized ArrayBuffer.
   */
  public async toBuffer(value: T): Promise<ArrayBuffer> {
    return await this.toSyncBuffer(value);
  }

  /**
   * Deserializes an ArrayBuffer into a value using the schema.
   *
   * Array items that take no bytes, such as nulls, can make at most 10 million
   * values, as a wrong count could otherwise use up all memory.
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
   * @param resolvers The resolvers made so far, when this is part of another one.
   * Types that contain other types pass it on to them, so that a record that
   * contains itself can refer back to its own resolver.
   * @returns A resolver for reading the writer type as this type.
   */
  public abstract createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver;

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
    const tap = this.#encode(value);
    const { buffer } = tap.toUint8Array();
    this.#keepSpareTap(tap);
    return buffer;
  }

  /**
   * Serializes a value into a byte array that you supply, such as one that you
   * reuse or send in pieces, instead of a new buffer for each value.
   *
   * If this throws, `target` is as it was.
   * @param value The value to serialize.
   * @param target The array to write to. The rest of it stays as it was.
   * @param offset Where in `target` the value starts.
   * @returns How many bytes were written.
   * @throws RangeError when the value does not fit, or `offset` is not a
   * position in `target`.
   * @throws ValidationError when the value is not valid for the schema.
   * @throws TypeError when `target` is not a `Uint8Array`.
   */
  public encodeInto(value: T, target: Uint8Array, offset = 0): number {
    checkIsUint8Array(target, "The target");
    if (!Number.isInteger(offset) || offset < 0 || offset > target.length) {
      throw new RangeError(
        `Offset ${offset} is not a position in a target of ${target.length} bytes`,
      );
    }
    const tap = this.#encode(value);
    const { length } = tap;
    const fits = length <= target.length - offset;
    if (fits) {
      tap.copyTo(target, offset);
    }
    this.#keepSpareTap(tap);
    if (!fits) {
      throw new RangeError(
        `The value takes ${length} bytes, but only ${
          target.length - offset
        } are left in the target after offset ${offset}`,
      );
    }
    return length;
  }

  /** Serializes a value into a tap, to give to `#keepSpareTap` after use. */
  #encode(value: T): DirectSyncWritableTap {
    // Taken while in use, so that a nested call (from a getter on the value,
    // say) does not write into the same tap.
    const tap = this.#spareTap ?? new DirectSyncWritableTap();
    this.#spareTap = undefined;
    tap.truncate(0);
    if (this.validateWrites) {
      this.appendTo(tap, value);
    } else {
      this.writeSyncUnchecked(tap, value);
    }
    return tap;
  }

  #keepSpareTap(tap: DirectSyncWritableTap): void {
    if (tap.capacity <= MAX_SPARE_CAPACITY) {
      this.#spareTap = tap;
    }
  }

  /**
   * Deserializes a value from a byte array, which may be a view of part of a
   * larger buffer, such as one message in a network frame. The bytes are not
   * copied first, as they have to be for {@link fromSyncBuffer}.
   *
   * `bytes` and `fixed` values are views of the given array, so do not change
   * it while they are in use, or copy them with `slice()` first.
   *
   * Array items that take no bytes, such as nulls, can make at most 10 million
   * values, as a wrong count could otherwise use up all memory.
   * @param bytes The bytes of exactly one value.
   * @returns The deserialized value.
   * @throws Error when bytes are missing, or left over after the value.
   * @throws TypeError when `bytes` is not a `Uint8Array`.
   */
  public fromBytes(bytes: Uint8Array): T {
    // For a Node.js Buffer, values would be Buffers too. Callers may copy a value
    // with `slice()`, which does not copy a Buffer.
    checkIsUint8Array(bytes, "The bytes to read");
    const plain = bytes.constructor === Uint8Array
      ? bytes
      : new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.length);
    const tap = new DirectSyncReadableTap(plain);
    const value = this.readSync(tap);
    if (tap.pos !== bytes.length) {
      throw new Error("Extra data after value");
    }
    return value;
  }

  /**
   * Deserializes an ArrayBuffer into a value synchronously using the schema.
   *
   * Array items that take no bytes, such as nulls, can make at most 10 million
   * values, as a wrong count could otherwise use up all memory.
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
   * Checks a value while writing it, which is faster than walking through it
   * once to check it and again to write it.
   *
   * It may have written part of the value before it finds a problem, so only
   * {@link appendTo} should call it, and other types on their children. The
   * error it throws only says that the value is invalid, not where.
   *
   * This checks first and then writes. Types override it when they can do both
   * at once, accepting the values that their `check` does and throwing a
   * ValidationError for all others. (Unions also refuse a branch value that is
   * undefined, which only a custom branch type could accept.) Overrides are not inherited: a subclass that
   * does not define its own checks first and then writes.
   *
   * @internal
   * @param tap The tap to write to.
   * @param value The value to check and write.
   */
  public writeSyncChecked(tap: DirectSyncWritableTap, value: T): void {
    if (!this.check(value)) {
      throwInvalidError([], value, this);
    }
    this.writeSyncUnchecked(tap, value);
  }

  /**
   * Checks a value and writes it after what the tap already holds. When that
   * fails, the tap is left as it was.
   *
   * @internal Used for one-shot buffers and file blocks.
   * @param tap The tap to write to.
   * @param value The value to check and write.
   * @throws ValidationError when the value does not match the schema.
   */
  public appendTo(tap: DirectSyncWritableTap, value: T): void {
    const start = tap.length;
    try {
      this.writeSyncChecked(tap, value);
    } catch (error) {
      tap.truncate(start);
      if (error instanceof ValidationError) {
        // Check again, now recording the path to the problem for the error.
        this.check(value, throwInvalidError, []);
      }
      throw error;
    }
  }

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

/** Refuses other typed arrays, whose length is not in bytes, and ArrayBuffers. */
function checkIsUint8Array(value: Uint8Array, name: string): void {
  // The first test is only there because it is faster.
  if (value?.constructor !== Uint8Array && !isUint8Array(value)) {
    throw new TypeError(`${name} must be a Uint8Array`);
  }
}
