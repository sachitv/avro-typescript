import {
  createWriterUnionResolver,
  isWriterUnion,
} from "../complex/writer_union_resolver.ts";
import type { RecordResolverCache } from "../complex/record_resolver_cache.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { Resolver } from "../resolver.ts";
import { NamedType } from "../complex/named_type.ts";
import { Type } from "../type.ts";
import { safeStringify } from "../json.ts";
import type { JSONType } from "../type.ts";
import {
  assertReferable,
  sameSchema,
  type SchemaJSONScope,
} from "../schema_json_scope.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";

/**
 * Base class for Avro logical types that wrap an underlying physical type
 * while exposing a richer TypeScript representation.
 */
export abstract class LogicalType<TValue, TUnderlying> extends Type<TValue> {
  /** Marks logical types for modules that cannot import this one. */
  static readonly __AVRO_LOGICAL_TYPE__ = true;

  /** The underlying type that this logical type wraps. */
  protected readonly underlyingType: Type<TUnderlying>;

  /**
   * Constructs a new LogicalType.
   * @param underlyingType - The underlying type to wrap.
   */
  protected constructor(underlyingType: Type<TUnderlying>, validate = true) {
    super(validate);
    this.underlyingType = underlyingType;
  }

  /**
   * Gets the underlying type that this logical type wraps.
   */
  public getUnderlyingType(): Type<TUnderlying> {
    return this.underlyingType;
  }

  /**
   * Checks if a value is an instance of the logical type's value.
   */
  protected abstract isInstance(value: unknown): value is TValue;
  /**
   * Converts the logical value to its underlying representation.
   */
  protected abstract toUnderlying(value: TValue): TUnderlying;
  /**
   * Converts the underlying representation to the logical value.
   */
  protected abstract fromUnderlying(value: TUnderlying): TValue;

  /**
   * Converts a value from the underlying type to the logical type value.
   * @param value The underlying value.
   */
  public convertFromUnderlying(value: TUnderlying): TValue {
    return this.fromUnderlying(value);
  }

  /**
   * Determines if this logical type is compatible with the writer logical type for reading.
   */
  protected canReadFromLogical(
    _writer: LogicalType<unknown, unknown>,
  ): boolean {
    return _writer.constructor === this.constructor;
  }

  /**
   * Deserializes a logical value from an ArrayBuffer.
   * @param buffer The buffer to deserialize from.
   */
  public override async fromBuffer(buffer: ArrayBuffer): Promise<TValue> {
    const underlying = await this.underlyingType.fromBuffer(buffer);
    return this.fromUnderlying(underlying);
  }

  /**
   * Converts a synchronous buffer into the logical value by decoding the underlying type.
   */
  public override fromSyncBuffer(buffer: ArrayBuffer): TValue {
    const underlying = this.underlyingType.fromSyncBuffer(buffer);
    return this.fromUnderlying(underlying);
  }

  /**
   * Checks if the given value is valid for this type.
   * @param value The value to validate.
   * @param opts Optional validation options.
   */
  public override isValid(
    value: unknown,
    opts?: { errorHook?: ErrorHook },
  ): boolean {
    return this.check(value, opts?.errorHook, []);
  }

  /**
   * Validates the value against this type, reporting errors via the hook if provided.
   * @param value The value to check.
   * @param errorHook Optional hook for reporting validation errors.
   * @param path The path to the value in the schema.
   */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    if (!this.isInstance(value)) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    let underlying: TUnderlying;
    try {
      underlying = this.toUnderlying(value);
    } catch {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    return this.underlyingType.check(underlying, errorHook, path);
  }

  /**
   * Clones a value, ensuring it is valid for this type.
   */
  public override cloneFromValue(value: unknown): TValue {
    if (!this.isInstance(value)) {
      throwInvalidError([], value, this);
    }
    let underlying: TUnderlying;
    try {
      underlying = this.toUnderlying(value);
    } catch {
      throwInvalidError([], value, this);
    }
    // Not `check`, which refuses a record with a missing field: the clone fills
    // in its default. The clone can also convert a value, like a string to bytes.
    return this.fromUnderlying(this.underlyingType.cloneFromValue(underlying));
  }

  /**
   * Encodes a logical value as the JSON of its underlying value.
   */
  public override defaultToJSON(value: TValue): JSONType {
    return this.underlyingType.defaultToJSON(this.toUnderlying(value));
  }

  /**
   * Reads a logical default. The Avro specification gives it in the
   * underlying type's JSON encoding (`timestamp-millis` as a number, a
   * decimal as a bytes string); schemas built in code may instead give the
   * logical value (a `Date`, a `bigint`), which is kept as it is.
   */
  public override defaultFromJSON(value: unknown): unknown {
    if (this.isValid(value)) {
      return value;
    }
    return this.fromUnderlying(
      this.underlyingType.cloneFromValue(
        this.underlyingType.defaultFromJSON(value),
      ),
    );
  }

  /**
   * Compares two values by comparing their underlying representations.
   */
  public override compare(val1: TValue, val2: TValue): number {
    const u1 = this.toUnderlying(val1);
    const u2 = this.toUnderlying(val2);
    return this.underlyingType.compare(u1, u2);
  }

  /**
   * Generates a random value by generating a random underlying value and converting it.
   */
  public override random(): TValue {
    const underlying = this.underlyingType.random();
    return this.fromUnderlying(underlying);
  }

  /**
   * Writes logical value without validation.
   * Applies the logical transform but uses the underlying type's unchecked writer.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: TValue,
  ): Promise<void> {
    const underlying = this.toUnderlying(value);
    await this.underlyingType.writeUnchecked(tap, underlying);
  }

  /**
   * Writes logical value without validation synchronously.
   * Applies the logical transform but uses the underlying type's unchecked writer.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: TValue,
  ): void {
    const underlying = this.toUnderlying(value);
    this.underlyingType.writeSyncUnchecked(tap, underlying);
  }

  /** Reads the value from the tap. */
  public override async read(tap: ReadableTapLike): Promise<TValue> {
    const underlying = await this.underlyingType.read(tap);
    return this.fromUnderlying(underlying);
  }

  /**
   * Reads the logical value synchronously from the underlying type.
   */
  public override readSync(tap: SyncReadableTapLike): TValue {
    const underlying = this.underlyingType.readSync(tap);
    return this.fromUnderlying(underlying);
  }

  /** Skips the value in the tap. */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    await this.underlyingType.skip(tap);
  }

  /**
   * Skips the logical value by skipping the underlying representation.
   */
  public override skipSync(tap: SyncReadableTapLike): void {
    this.underlyingType.skipSync(tap);
  }

  /** Matches the value in the taps. */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    return await this.underlyingType.match(tap1, tap2);
  }

  /**
   * Compares two sync taps by delegating to the underlying type match.
   */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    return this.underlyingType.matchSync(tap1, tap2);
  }

  /**
   * Creates a resolver for reading from the writer type, handling logical types specially.
   * @param writerType The writer schema type.
   * @param resolvers The resolvers made so far, when this is part of another one.
   */
  public override createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver {
    if (isWriterUnion(writerType)) {
      // Before unwrapping this type, as branches can be logical types too.
      return createWriterUnionResolver(this, writerType, resolvers);
    }
    if (writerType instanceof LogicalType) {
      if (!this.canReadFromLogical(writerType)) {
        throw new Error(
          "Schema evolution not supported between incompatible logical types.",
        );
      }
      const resolver = this.underlyingType.createResolver(
        writerType.getUnderlyingType() as Type<TUnderlying>,
        resolvers,
      );
      return new LogicalResolver(this, resolver);
    }

    const resolver = this.underlyingType.createResolver(
      writerType as Type<TUnderlying>,
      resolvers,
    );
    return new LogicalResolver(this, resolver);
  }

  /**
   * Ensures the value is valid for this logical type.
   * @param value The value to validate.
   * @param path The path for error reporting.
   */
  protected ensureValid(value: TValue, path: string[]): void {
    this.check(value, throwInvalidError, path);
  }

  /**
   * Returns the JSON representation of this logical type.
   */
  public abstract override toJSON(): JSONType;
}

class LogicalResolver<TValue, TUnderlying> extends Resolver<TValue> {
  #logicalType: LogicalType<TValue, TUnderlying>;
  #resolver: Resolver<TUnderlying>;

  constructor(
    logicalType: LogicalType<TValue, TUnderlying>,
    resolver: Resolver<TUnderlying>,
  ) {
    super(logicalType);
    this.#logicalType = logicalType;
    this.#resolver = resolver;
  }

  public override async read(tap: ReadableTapLike): Promise<TValue> {
    const underlying = await this.#resolver.read(tap);
    return this.#logicalType.convertFromUnderlying(underlying);
  }

  /**
   * Synchronously resolves logical values emitted by resolved streams.
   */
  public override readSync(tap: SyncReadableTapLike): TValue {
    const underlying = this.#resolver.readSync(tap);
    return this.#logicalType.convertFromUnderlying(underlying);
  }
}

/**
 * Logical type variant for named Avro schemas (record, enum, fixed) that keeps
 * track of the fully qualified name and aliases of the underlying type.
 */
/**
 * Logical type variant for named Avro schemas (record, enum, fixed) that keeps
 * track of the fully qualified name and aliases of the underlying type.
 */
export abstract class NamedLogicalType<TValue, TUnderlying>
  extends LogicalType<TValue, TUnderlying> {
  /** The underlying named type. */
  protected readonly namedType: NamedType<TUnderlying>;

  /**
   * Creates a new NamedLogicalType.
   * @param namedType The underlying named type.
   */
  protected constructor(namedType: NamedType<TUnderlying>, validate = true) {
    super(namedType, validate);
    this.namedType = namedType;
  }

  /**
   * Gets the full name of the underlying type.
   */
  public getFullName(): string {
    return this.namedType.getFullName();
  }

  /**
   * Gets the namespace of the underlying type.
   */
  public getNamespace(): string {
    return this.namedType.getNamespace();
  }

  /**
   * Gets the aliases of the underlying type.
   */
  public getAliases(): string[] {
    return this.namedType.getAliases();
  }
}

/**
 * Helper to attach a logicalType annotation to an underlying Avro schema JSON.
 */
export function withLogicalTypeJSON(
  underlying: JSONType,
  logicalType: string,
  extras: Record<string, unknown> = {},
): JSONType {
  if (typeof underlying === "string") {
    return { type: underlying, logicalType, ...extras };
  }
  if (
    underlying && typeof underlying === "object" && !Array.isArray(underlying)
  ) {
    return { ...underlying, logicalType, ...extras };
  }
  throw new Error(
    "Unsupported underlying schema for logical type serialization.",
  );
}

/**
 * Writes a logical type's schema within `scope`, passing the scope on to the
 * underlying type.
 *
 * A logical type over a named type (a decimal, uuid, or duration over a fixed)
 * is written on the fixed's definition, and the parser maps the fixed's name to
 * the logical type:
 *
 * - Not yet defined: the fixed's definition is written with the annotation,
 *   and the name now stands for the logical type.
 * - Defined by this logical type (or one with the same schema): the bare name.
 * - Defined as a plain fixed, or with a different logical type: refused. The
 *   specification does not say if a logical type can be added to a type's name.
 *   This library's parser accepts that, but other libraries may not.
 *
 * @param logical The logical type being written.
 * @param underlying Its underlying type.
 * @param logicalType The `logicalType` value, e.g. `"decimal"`.
 * @param extras Other attributes of the annotation, e.g. `precision`.
 * @param scope The scope of the schema being written.
 * @returns The JSON schema.
 * @throws Error when the name was defined by a different type, as a plain
 * type, or with a different logical type, since a reference could not say
 * which is meant.
 */
export function logicalTypeSchemaJSON(
  logical: Type,
  underlying: Type,
  logicalType: string,
  extras: Record<string, unknown>,
  scope: SchemaJSONScope,
): JSONType {
  if (!(underlying instanceof NamedType)) {
    return withLogicalTypeJSON(
      underlying.schemaJSON(scope),
      logicalType,
      extras,
    );
  }

  const fullName = underlying.getFullName();
  const defined = scope.defined.get(fullName);
  if (defined === undefined) {
    const json = underlying.schemaJSON(scope);
    scope.defined.get(fullName)!.logical = logical;
    return withLogicalTypeJSON(json, logicalType, extras);
  }

  assertReferable(underlying, defined, scope);
  if (defined.logical === undefined) {
    throw new Error(
      `Cannot apply logicalType ${logicalType} to ${fullName}: the schema already defines it without one. Add the logicalType to its definition instead.`,
    );
  }
  if (!sameSchema(defined.logical, logical, scope)) {
    throw new Error(
      `Duplicate Avro type name: ${fullName} is already defined as ${
        safeStringify(defined.logical.toJSON()).trim()
      }`,
    );
  }
  return fullName;
}
