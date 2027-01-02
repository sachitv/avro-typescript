import { createWriterUnionResolver } from "./writer_union_resolver.ts";
import type { RecordResolverCache } from "./record_resolver_cache.ts";
import { type CheckedSyncWriter, getCodegen } from "../codegen/codegen.ts";
import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import { BaseType } from "../base_type.ts";
import { isPlainObject } from "./is_plain_object.ts";
import { getNamedType } from "../internal/get_named_type.ts";
import type { NamedType } from "./named_type.ts";
import { EnumType } from "./enum_type.ts";
import { FixedType } from "./fixed_type.ts";
import { RecordType } from "./record_type.ts";
import { ArrayType } from "./array_type.ts";
import { MapType } from "./map_type.ts";
import { DefaultMatcher } from "./default_matcher.ts";
import { kindOfBranch, kindOfValue, type ValueKind } from "./value_kind.ts";
import { internString } from "./record_field.ts";
import { LogicalType } from "../logical/logical_type.ts";
import { LongType } from "../primitive/long_type.ts";
import { SafeLongType } from "../primitive/safe_long_type.ts";
import { Resolver } from "../resolver.ts";
import { type JSONType, Type } from "../type.ts";
import { safeStringify } from "../json.ts";
import { isWriterLogicalType } from "../logical/writer_logical_type.ts";
import { SchemaJSONScope } from "../schema_json_scope.ts";
import { describeSchema, type ErrorHook, throwInvalidError } from "../error.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import {
  type CompiledReader,
  compiledRecordReader,
  type CompiledRecordReaderProvider,
  type CompiledSyncReader,
  compiledSyncRecordReader,
  type CompiledSyncRecordReaderProvider,
} from "./record_reader_strategy.ts";

/**
 * Represents a wrapped value for a union type.
 */
export type UnionWrappedValue = Record<string, unknown>;
/**
 * Represents a value for a union type, which can be a wrapped value or null.
 * With the `wrapUnions` option, it can also be a value of any of the types.
 */
export type UnionValue = UnionWrappedValue | null;

/**
 * Parameters for creating a UnionType.
 */
export interface UnionTypeParams {
  /** The types that make up the union. */
  types: Type[];
  /** Whether to validate during writes. Defaults to true. */
  validate?: boolean;
  /**
   * Whether values are wrapped in the name of their branch. TypeScript only
   * knows wrapped values as those of this class. Use `createType`, which returns
   * a type for any value, to give it others.
   */
  wrapUnions?: UnionWrapping;
}

/**
 * Whether the values of unions are wrapped in an object that names their branch,
 * such as `{ string: "abc" }`. Null never is.
 *
 * - `"always"`: they are. This is the default.
 * - `"auto"`: they are not, except in unions where that would be ambiguous: two
 *   types with values that look the same in JavaScript, such as `int` and
 *   `double`, or `string` and an enum. Adding such a type to a union changes
 *   the values of the whole union, which `"never"` turns into an error.
 * - `"never"`: they are not. Creating a type with an ambiguous union throws, or
 *   its first use if the union is inside a record.
 */
export type UnionWrapping = "always" | "auto" | "never";

/** One of the types of a union. */
export interface BranchInfo {
  /** The type itself. */
  readonly type: Type;
  /** The key of its values. */
  readonly name: string;
  /** Whether it is the null type, whose value has no key. */
  readonly isNull: boolean;
}

/**
 * Returns the one key of a wrapped union value, or undefined when the value is
 * not wrapped properly. Null values are not wrapped, so "null" is not allowed.
 */
export function getWrappedBranchName(value: unknown): string | undefined {
  if (!isPlainObject(value)) {
    return undefined;
  }
  // Much faster than making an array with Object.keys.
  let name: string | undefined;
  for (const key in value) {
    if (Object.hasOwn(value, key)) {
      if (name !== undefined) {
        return undefined;
      }
      name = key;
    }
  }
  return name === "null" ? undefined : name;
}

function wrapUnionValue(name: string, value: unknown): UnionWrappedValue {
  // Assignment lets V8 use a cached hidden-class transition. A computed-key
  // object literal takes the slower generic property-definition path.
  // `__proto__` is a valid Avro name but the one key whose assignment would
  // invoke the legacy prototype setter instead of creating an own property,
  // so that rare branch name takes the defineProperty path.
  if (name === "__proto__") {
    const wrapped: UnionWrappedValue = {};
    Object.defineProperty(wrapped, name, {
      configurable: true,
      enumerable: true,
      value,
      writable: true,
    });
    return wrapped;
  }
  const wrapped: UnionWrappedValue = {};
  wrapped[name] = value;
  return wrapped;
}

/** @internal */
/**
 * Gets the branch name for a given type.
 * @param type The type to get the name for.
 * @returns The branch name.
 * @internal
 */
export function getBranchTypeName(type: Type): string {
  // A logical type does not change the name: "For Avro's named types (record,
  // fixed or enum) the user-specified name is used".
  const named = getNamedType(type);
  if (named) {
    return named.getFullName();
  }
  // Named by their Avro type alone; their JSON would also write their items
  // or values, which can fail (a NaN field default) and is not needed here.
  if (type instanceof ArrayType) {
    return "array";
  }
  if (type instanceof MapType) {
    return "map";
  }

  const schema = type.toJSON();
  if (typeof schema === "string") {
    return schema;
  }

  if (schema && typeof schema === "object") {
    const maybeType = (schema as Record<string, unknown>).type;
    if (typeof maybeType === "string") {
      return maybeType;
    }
  }

  throw new Error("Unable to determine union branch name.");
}

/** Checks for a decimal, UUID or duration that is stored as a fixed. */
function isLogicalFixed(type: Type): boolean {
  return type instanceof LogicalType &&
    type.getUnderlyingType() instanceof FixedType;
}

/** Refuses values of the `wrapUnions` option that do not exist. */
export function checkUnionWrapping(wrapUnions: UnionWrapping): void {
  if (!["always", "auto", "never"].includes(wrapUnions)) {
    throw new TypeError(
      `wrapUnions must be "always", "auto" or "never", got ${
        safeStringify(wrapUnions)
      }`,
    );
  }
}

/**
 * Gets the name of each branch of a union.
 *
 * A named type may itself be called "map" or "array": the specification permits
 * it, as it "is always unambiguous for binary serialization". Next to a map or
 * an array, a logical type on such a type is called by its Avro type instead,
 * like "fixed", as both would have the same key.
 */
function getBranchNames(types: Type[]): string[] {
  const names = types.map(getBranchTypeName);
  const unnamed = new Set(names.filter((_, i) => !getNamedType(types[i])));
  return names.map((name, i) => {
    const type = types[i];
    const isLogicalNamed = type instanceof LogicalType && getNamedType(type);
    return isLogicalNamed && unnamed.has(name)
      ? (type.toJSON() as { type: string }).type
      : name;
  });
}

/**
 * Avro `union` type that supports values conforming to one of multiple schemas.
 */
export class UnionType extends BaseType<UnionValue> {
  /** Marks union types for modules that cannot import this one. */
  static readonly __AVRO_UNION_TYPE__ = true;

  readonly #types: Type[];
  readonly #branches: BranchInfo[];
  readonly #indices: Map<string, number>;
  readonly #hasCompiledRecordReaders: boolean;
  /**
   * The index of the branch for each kind of value, or for `undefined` if it can
   * be any. Not set when values are wrapped.
   */
  readonly #indicesByKind?: ReadonlyMap<ValueKind | undefined, number>;
  #compiledReaders?: Array<CompiledReader | null>;
  #compiledSyncReaders?: Array<CompiledSyncReader | null>;
  // Made when first used, and null if there is nothing to make them with.
  #generatedReader?: CompiledSyncReader | null;
  #generatedWriter?: CheckedSyncWriter | null;

  /**
   * Creates a new UnionType.
   * @param params The union type parameters.
   */
  constructor(params: UnionTypeParams) {
    super(params.validate ?? true);

    const { types } = params;
    if (!Array.isArray(types)) {
      throw new Error("UnionType requires an array of branch types.");
    }
    if (types.length === 0) {
      throw new Error("UnionType requires at least one branch type.");
    }

    this.#types = [];
    this.#branches = [];
    this.#indices = new Map();

    for (const type of types) {
      if (!(type instanceof Type)) {
        throw new Error("UnionType branches must be Avro types.");
      }
      if (type instanceof UnionType) {
        throw new Error("Unions cannot be directly nested.");
      }
    }

    const names = getBranchNames(types);
    types.forEach((type, index) => {
      // Branch names become property keys on every wrapped union value; the
      // interned copy keeps those keyed stores on V8's fast path (see
      // internString in record_field.ts).
      const name = internString(names[index]);
      if (this.#indices.has(name)) {
        throw new Error(`Duplicate union branch of type name: ${name}`);
      }

      const branch: BranchInfo = {
        type,
        name,
        isNull: name === "null",
      };

      this.#types.push(type);
      this.#branches.push(branch);
      this.#indices.set(name, index);
    });
    this.#acceptOldFixedName();

    this.#hasCompiledRecordReaders = this.#types.some((type) =>
      compiledRecordReader in type
    );
    this.#indicesByKind = this.#mapKinds(params.wrapUnions);
  }

  /** Decides if values can be told apart without the name of their branch. */
  #mapKinds(
    wrapUnions: UnionWrapping = "always",
  ): Map<ValueKind | undefined, number> | undefined {
    checkUnionWrapping(wrapUnions);
    if (wrapUnions === "always") {
      return undefined;
    }
    const indices = new Map<ValueKind | undefined, number>();
    let isAmbiguous = false;
    this.#branches.forEach((branch, index) => {
      const kind = kindOfBranch(branch);
      isAmbiguous ||= indices.has(kind);
      indices.set(kind, index);
    });
    // Values of unknown types can look like those of any other, except null.
    isAmbiguous ||= indices.has(undefined) &&
      indices.size > (indices.has("null") ? 2 : 1);
    if (!isAmbiguous) {
      return indices;
    }
    if (wrapUnions === "never") {
      throw new Error(
        `Values of the union of ${
          this.#branches.map(({ name }) => name).join(", ")
        } have to name their type, as some of these have values that look the same in JavaScript. Use wrapUnions "auto" or "always".`,
      );
    }
    return undefined;
  }

  /** Whether values are wrapped in the name of their branch. */
  public isWrapped(): boolean {
    return this.#indicesByKind === undefined;
  }

  /** Finds the branch of a value that is not wrapped. */
  #findBranchIndex(
    indices: ReadonlyMap<ValueKind | undefined, number>,
    value: unknown,
  ): number | undefined {
    const index = indices.get(kindOfValue(value));
    return index === undefined && value !== null && value !== undefined
      ? indices.get(undefined)
      : index;
  }

  /** Makes the union's value out of that of a branch other than null. */
  #toUnionValue({ name }: BranchInfo, value: unknown): UnionValue {
    return this.#indicesByKind
      ? value as UnionValue
      : wrapUnionValue(name, value);
  }

  /**
   * Accepts the name "fixed" for a logical type on a fixed, next to its real
   * name. Earlier versions used it, so values and field defaults have it. It is
   * left out when it could mean more than one branch.
   */
  #acceptOldFixedName(): void {
    const candidates = this.#branches.filter(({ type }) =>
      isLogicalFixed(type)
    );
    if (candidates.length === 1 && !this.#indices.has("fixed")) {
      this.#indices.set("fixed", this.#branches.indexOf(candidates[0]));
    }
  }

  /**
   * Gets the types in this union.
   */
  public getTypes(): Type[] {
    return this.#types.slice();
  }

  /** Gets the branches in order. @internal */
  public getBranches(): readonly BranchInfo[] {
    return this.#branches;
  }

  /** Gets the index of the branch for each key of a value. @internal */
  public getBranchIndices(): ReadonlyMap<string, number> {
    return this.#indices;
  }

  /**
   * Checks if the given value conforms to this union type.
   * For null values, verifies if a null branch exists.
   * For wrapped values, ensures it's an object with a single key matching a branch name,
   * and validates the inner value against the corresponding branch type.
   * @param value The value to check.
   * @param errorHook Optional error hook for validation errors.
   * @param path The current path for error reporting.
   * @returns True if the value is valid, false otherwise.
   */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    if (this.#indicesByKind) {
      const index = this.#findBranchIndex(this.#indicesByKind, value);
      if (index === undefined) {
        errorHook?.(path.slice(), value, this);
        return false;
      }
      return this.#branches[index].type.check(value, errorHook, path);
    }
    if (value === null) {
      const hasNull = this.#indices.has("null");
      if (!hasNull && errorHook) {
        errorHook(path.slice(), value, this);
      }
      return hasNull;
    }

    if (!isPlainObject(value)) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    const keys = Object.keys(value);
    if (keys.length !== 1) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    const key = keys[0];

    // Handle the case where the key itself is "null", this should never validate.
    if (key === "null") {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    const branchIndex = this.#indices.get(key);
    if (branchIndex === undefined) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    const branch = this.#branches[branchIndex];
    const branchValue = value[key];
    // Optimization: Use push/pop instead of spread to avoid allocation during recursion
    if (errorHook) {
      path.push(key);
    }
    const isValid = branch.type.check(branchValue, errorHook, path);
    if (errorHook) {
      path.pop();
    }

    if (!isValid && errorHook) {
      // Underlying type already invoked errorHook with extended path.
      return false;
    }

    return isValid;
  }

  /**
   * Writes union value without validation.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: UnionValue,
  ): Promise<void> {
    const { index, branchValue } = this.#resolveBranch(value);
    await tap.writeInt(index);
    if (branchValue !== undefined) {
      await this.#branches[index].type.writeUnchecked(
        tap,
        branchValue as never,
      );
    }
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: UnionValue,
  ): void {
    if (this.#generatedWriter === undefined) {
      this.#generatedWriter = getCodegen()?.unionWriter(this) ?? null;
    }
    if (this.#generatedWriter) {
      this.#generatedWriter(tap, value);
      return;
    }
    if (this.#indicesByKind) {
      const index = this.#findBranchIndex(this.#indicesByKind, value);
      if (index === undefined) {
        throwInvalidError([], value, this);
      }
      tap.writeInt(index);
      this.#branches[index].type.writeSyncChecked(tap, value as never);
      return;
    }
    const name = value === null ? "null" : getWrappedBranchName(value);
    const index = name === undefined ? undefined : this.#indices.get(name);
    if (index === undefined) {
      throwInvalidError([], value, this);
    }
    tap.writeInt(index);
    if (value === null) {
      return;
    }
    const branchValue = value[name!];
    if (branchValue === undefined) {
      throwInvalidError([], value, this);
    }
    this.#branches[index].type.writeSyncChecked(tap, branchValue as never);
  }

  /**
   * Writes union value without validation synchronously.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: UnionValue,
  ): void {
    const { index, branchValue } = this.#resolveBranch(value);
    tap.writeInt(index);
    if (branchValue !== undefined) {
      this.#branches[index].type.writeSyncUnchecked(
        tap,
        branchValue as never,
      );
    }
  }

  /**
   * Deserializes a union value from the readable tap.
   * Reads the branch index, and if not null, reads the branch value and wraps it in an object.
   * @param tap The readable tap to read from.
   * @returns The deserialized union value.
   */
  public override async read(tap: ReadableTapLike): Promise<UnionValue> {
    const index = await this.#readBranchIndex(tap);
    const branch = this.#branches[index];
    if (branch.isNull) {
      return null;
    }
    const reader = this.#hasCompiledRecordReaders
      ? this.#getCompiledReaders()[index]
      : null;
    const branchValue = reader
      ? await reader(tap)
      : await branch.type.read(tap);
    return this.#toUnionValue(branch, branchValue);
  }

  /**
   * Reads a union branch index and its payload synchronously.
   */
  /**
   * Delegates synchronous read to the branch resolver.
   */
  public override readSync(tap: SyncReadableTapLike): UnionValue {
    if (this.#generatedReader === undefined) {
      this.#generatedReader = getCodegen()?.unionReader(this) ?? null;
    }
    if (this.#generatedReader) {
      return this.#generatedReader(tap) as UnionValue;
    }
    const index = this.#readBranchIndexSync(tap);
    const branch = this.#branches[index];
    if (branch.isNull) {
      return null;
    }
    const reader = this.#hasCompiledRecordReaders
      ? this.#getCompiledSyncReaders()[index]
      : null;
    const branchValue = reader ? reader(tap) : branch.type.readSync(tap);
    return this.#toUnionValue(branch, branchValue);
  }

  /**
   * Skips over a union value in the readable tap.
   * Reads the branch index and skips the branch value if not null.
   * @param tap The readable tap to skip in.
   */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    const index = await this.#readBranchIndex(tap);
    const branch = this.#branches[index];
    if (!branch.isNull) {
      await branch.type.skip(tap);
    }
  }

  /**
   * Skips a union value by skipping its branch payload synchronously.
   */
  public override skipSync(tap: SyncReadableTapLike): void {
    const index = this.#readBranchIndexSync(tap);
    const branch = this.#branches[index];
    if (!branch.isNull) {
      branch.type.skipSync(tap);
    }
  }

  /**
   * Creates a deep clone of the given value as a union value.
   * Handles null values and wrapped objects by cloning the inner value using the branch type.
   * @param value The value to clone.
   * @returns The cloned union value.
   */
  public override cloneFromValue(value: unknown): UnionValue {
    if (value === null) {
      if (!this.#indices.has("null")) {
        throw new Error("Cannot clone null for a union without null branch.");
      }
      return null;
    }

    const { index, branchValue } = this.#resolveBranch(value);
    if (branchValue === undefined) {
      return null;
    }

    const cloned = this.#branches[index].type.cloneFromValue(branchValue);
    return this.#toUnionValue(this.#branches[index], cloned);
  }

  /**
   * Reads a union default. The specification says that it is given as it is,
   * without the name of a branch: "Default values for union fields correspond
   * to the first schema that matches in the union."
   *
   * Earlier versions of this library wrapped it in the name of its branch, as
   * in `{ "string": "abc" }`. That is accepted when no branch matches.
   */
  public override defaultFromJSON(value: unknown): unknown {
    if (value === null) {
      return value;
    }
    const match = this.#matchDefault(value);
    if (match) {
      return this.#readDefault(match, value);
    }
    if (!isPlainObject(value)) {
      return value;
    }
    const keys = Object.keys(value);
    const key = keys[0];
    const index = keys.length === 1 ? this.#indices.get(key) : undefined;
    if (index === undefined) {
      // Not a union default at all: left for cloneFromValue to reject.
      return value;
    }
    const branch = this.#branches[index];
    return this.#readDefault(branch, value[key]);
  }

  #readDefault(branch: BranchInfo, json: unknown): UnionValue {
    const value = branch.type.defaultFromJSON(json);
    return this.#toUnionValue(
      branch,
      // Some types leave a value as it is in JSON until it is cloned, such as a
      // number for a long. Without its name, the branch could not be found then.
      this.isWrapped() ? value : branch.type.cloneFromValue(value),
    );
  }

  /** Finds the first branch that a default matches. */
  #matchDefault(value: unknown): BranchInfo | undefined {
    const matcher = new DefaultMatcher();
    return this.#branches.find(({ type }) => matcher.matches(type, value));
  }

  /**
   * Encodes a union value as a field default: the value of its branch, without
   * the branch's name.
   * @throws Error when that would be read as another branch. That includes a
   * record that only matches an earlier one because its optional fields are
   * written as well.
   */
  public override defaultToJSON(value: UnionValue): JSONType {
    const { index, branchValue } = this.#resolveBranch(value);
    if (branchValue === undefined) {
      return null;
    }
    const branch = this.#branches[index];
    const json = branch.type.defaultToJSON(branchValue);
    if (this.#matchDefault(json) !== branch) {
      throw new Error(
        `Cannot write a union default of type ${branch.name}: an earlier type in the union matches it as well, so it would be read as that.`,
      );
    }
    return json;
  }

  /**
   * Compares two union values for ordering.
   * First compares by branch index; if equal, compares the branch values using the branch type's compare method.
   * @param val1 The first union value.
   * @param val2 The second union value.
   * @returns Negative if val1 < val2, zero if equal, positive if val1 > val2.
   */
  public override compare(val1: UnionValue, val2: UnionValue): number {
    const branch1 = this.#resolveBranch(val1);
    const branch2 = this.#resolveBranch(val2);

    if (branch1.index === branch2.index) {
      if (branch1.branchValue === undefined) {
        return 0;
      }
      return this.#branches[branch1.index].type.compare(
        branch1.branchValue,
        branch2.branchValue as unknown,
      );
    }

    return branch1.index < branch2.index ? -1 : 1;
  }

  /**
   * Generates a random union value.
   * Selects a random branch and generates a random value for that branch, wrapping it appropriately.
   * @returns A random union value.
   */
  public override random(): UnionValue {
    const index = Math.floor(Math.random() * this.#branches.length);
    const branch = this.#branches[index];
    if (branch.isNull) {
      return null;
    }
    const value = branch.type.random();
    return this.#toUnionValue(branch, value);
  }

  /**
   * Returns the JSON representation of the union type.
   * An array of the JSON representations of each branch type.
   * @returns The JSON type array.
   */
  public override toJSON(): JSONType {
    return this.schemaJSON(new SchemaJSONScope());
  }

  /**
   * Returns the union's JSON schema within an enclosing schema, passing
   * `scope` on to each branch type.
   * @internal Called by types on their children; use `toJSON()` instead.
   */
  public override schemaJSON(scope: SchemaJSONScope): JSONType {
    return this.#types.map((type) => type.schemaJSON(scope));
  }

  /**
   * Compares two serialized union values from taps for ordering.
   * Reads the branch indices from both taps; if equal, compares the branch values using the branch type's match method.
   * @param tap1 The first readable tap.
   * @param tap2 The second readable tap.
   * @returns Negative if tap1 < tap2, zero if equal, positive if tap1 > tap2.
   */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    const idx1 = await this.#readBranchIndex(tap1);
    const idx2 = await this.#readBranchIndex(tap2);
    if (idx1 === idx2) {
      const branch = this.#branches[idx1];
      if (branch.isNull) {
        return 0;
      }
      return await branch.type.match(tap1, tap2);
    }
    return idx1 < idx2 ? -1 : 1;
  }

  /**
   * Compares union-encoded buffers synchronously.
   */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    const idx1 = this.#readBranchIndexSync(tap1);
    const idx2 = this.#readBranchIndexSync(tap2);
    if (idx1 === idx2) {
      const branch = this.#branches[idx1];
      if (branch.isNull) {
        return 0;
      }
      return branch.type.matchSync(tap1, tap2);
    }
    return idx1 < idx2 ? -1 : 1;
  }

  /**
   * Creates a resolver for schema evolution from the writer type to this union type.
   * If the writer is also a union, creates resolvers for each branch.
   * Otherwise uses the first branch that matches, even if a later one is the
   * same type. The specification says: "The first schema in the reader's union
   * that matches the writer's schema is recursively resolved against it."
   * The exception is a logical type, which goes before the plain types. With
   * `preferSameType`, the writer's own type goes before those it is promoted to.
   * @param writerType The writer type to resolve from.
   * @param resolvers The resolvers made so far, when this is part of another one.
   * @returns A resolver for the union value.
   */
  public override createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver<UnionValue> {
    if (writerType instanceof UnionType) {
      return createWriterUnionResolver(this, writerType, resolvers);
    }

    const candidates = this.#branchesByName(
      writerType,
      resolvers?.ignoreNamespaces ?? false,
    );
    const branches = this.#branchesToTry(
      writerType,
      candidates,
      resolvers?.preferSameType ?? false,
    );
    for (const branch of branches) {
      try {
        const resolver = branch.type.createResolver(writerType, resolvers);
        return new UnionBranchResolver(this, branch, resolver);
      } catch {
        // Continue searching for compatible branch.
      }
    }

    // Not left to the base class, which would try a logical type again as its
    // underlying type, and so match a different logical type.
    throw new Error(
      `Schema evolution not supported from writer type: ${
        describeSchema(writerType)
      } to reader type: ${describeSchema(this)}`,
    );
  }

  /**
   * Returns the branches in the order to try them for a writer's type. The
   * Avro specification has the first branch that matches win, but does not say
   * if logical types count. Here the same logical type goes before a plain
   * type, so that `["long", date]` reads a date written with it as a date.
   */
  #branchesToTry(
    writerType: Type,
    branches: BranchInfo[],
    preferSameType: boolean,
  ): BranchInfo[] {
    const isLogical = isWriterLogicalType(writerType);
    if (!isLogical && !preferSameType) {
      return branches;
    }
    const written = isLogical ? writerType.getUnderlyingType() : writerType;
    const rank = ({ type }: BranchInfo) => {
      if (isWriterLogicalType(type)) {
        // It refuses a different logical type. Plain data can be anything, such
        // as a string that is not a UUID, so there it is not the same type.
        return isLogical ? 0 : 2;
      }
      return preferSameType && isSameType(type, written) ? 1 : 2;
    };
    return [0, 1, 2].flatMap((wanted) =>
      branches.filter((branch) => rank(branch) === wanted)
    );
  }

  /**
   * Returns the branches that the name of the writer's type leaves to try,
   * after checking that it does not mean more than one of them.
   *
   * The specification says that aliases are "subject to the same uniqueness
   * constraints as names". That is only checked here, where aliases are used:
   * data written with such a schema can still be read without them.
   *
   * With `ignoreNamespaces`, a branch with the full name still wins. Only when
   * there is none do unqualified names count, so that the option never changes
   * which branch a value is read as when its full name already says so.
   *
   * @throws Error when it is a name or an alias of more than one branch.
   */
  #branchesByName(
    writerType: Type,
    ignoreNamespaces: boolean,
  ): BranchInfo[] {
    const writer = getNamedType(writerType);
    if (writer === undefined) {
      return this.#branches;
    }
    const name = writer.getFullName();
    if (!ignoreNamespaces) {
      checkNameIsUnique(
        name,
        this.#types.map(getNamedType).filter((type) => type?.matchesName(name)),
      );
      return this.#branches;
    }

    // A record and an enum that share a short name cannot be confused.
    const sameKind = this.#types.map(getNamedType).filter((type) =>
      type !== undefined && isSameKind(type, writer)
    );
    let matches = sameKind.filter((type) => type?.matchesName(name));
    if (matches.length === 0) {
      matches = sameKind.filter((type) => type?.matchesName(name, true));
    }
    checkNameIsUnique(name, matches);
    return this.#branches.filter((branch) => {
      const named = getNamedType(branch.type);
      return named === undefined || matches.includes(named);
    });
  }

  #resolveBranch(
    value: unknown,
  ): { index: number; branchValue: unknown | undefined } {
    if (this.#indicesByKind) {
      const index = this.#findBranchIndex(this.#indicesByKind, value);
      if (index === undefined) {
        throwInvalidError([], value, this);
      }
      return { index, branchValue: value === null ? undefined : value };
    }
    if (value === null) {
      const index = this.#indices.get("null");
      if (index === undefined) {
        throwInvalidError([], value, this);
      }
      return { index, branchValue: undefined };
    }

    if (!isPlainObject(value)) {
      throwInvalidError([], value, this);
    }

    const keys = Object.keys(value);
    if (keys.length !== 1) {
      throwInvalidError([], value, this);
    }

    const key = keys[0];
    const branchIndex = this.#indices.get(key);
    if (branchIndex === undefined) {
      throwInvalidError([], value, this);
    }

    const branch = this.#branches[branchIndex];
    const branchValue = value[key];

    if (!branch.isNull && branchValue === undefined) {
      throwInvalidError([], value, this);
    }

    if (branch.isNull && branchValue !== undefined) {
      throwInvalidError([], value, this);
    }

    return { index: branchIndex, branchValue };
  }

  #getCompiledReaders(): Array<CompiledReader | null> {
    return this.#compiledReaders ??= this.#branches.map(({ type }) => {
      const provider = type as Type & Partial<CompiledRecordReaderProvider>;
      const getReader = provider[compiledRecordReader];
      return typeof getReader === "function" ? getReader.call(provider) : null;
    });
  }

  #getCompiledSyncReaders(): Array<CompiledSyncReader | null> {
    return this.#compiledSyncReaders ??= this.#branches.map(({ type }) => {
      const provider = type as
        & Type
        & Partial<CompiledSyncRecordReaderProvider>;
      const getReader = provider[compiledSyncRecordReader];
      return typeof getReader === "function" ? getReader.call(provider) : null;
    });
  }

  async #readBranchIndex(tap: ReadableTapLike): Promise<number> {
    // Union indices are non-negative schema-array offsets. Avro int and long
    // share the same zig-zag varint encoding in this range, while readInt
    // avoids allocating BigInts for every decoded union value.
    const index = await tap.readInt();
    if (index < 0 || index >= this.#branches.length) {
      throw new Error(`Invalid union index: ${index}`);
    }
    return index;
  }

  /**
   * Decodes a branch index from a sync tap with validation.
   */
  #readBranchIndexSync(tap: SyncReadableTapLike): number {
    const index = tap.readInt();
    if (index < 0 || index >= this.#branches.length) {
      throw new Error(`Invalid union index: ${index}`);
    }
    return index;
  }
}

class UnionBranchResolver extends Resolver<UnionValue> {
  readonly #branch: BranchInfo;
  readonly #branchResolver: Resolver<unknown>;
  readonly #isWrapped: boolean;

  constructor(
    reader: UnionType,
    branch: BranchInfo,
    branchResolver: Resolver<unknown>,
  ) {
    super(reader);
    this.#branch = branch;
    this.#isWrapped = reader.isWrapped();
    this.#branchResolver = branchResolver;
  }

  public override async read(
    tap: ReadableTapLike,
  ): Promise<UnionValue> {
    const resolvedValue = await this.#branchResolver.read(tap);
    if (this.#branch.isNull) {
      return null;
    }
    return this.#isWrapped
      ? wrapUnionValue(this.#branch.name, resolvedValue)
      : resolvedValue as UnionValue;
  }

  /**
   * Reads the branch index synchronously and forwards to the per-branch resolver.
   */
  public override readSync(tap: SyncReadableTapLike): UnionValue {
    const resolvedValue = this.#branchResolver.readSync(tap);
    if (this.#branch.isNull) {
      return null;
    }
    return this.#isWrapped
      ? wrapUnionValue(this.#branch.name, resolvedValue)
      : resolvedValue as UnionValue;
  }
}

/** Checks if both are the same type in Avro, whatever the values look like. */
function isSameType(a: Type, b: Type): boolean {
  const isLong = (type: Type) =>
    type instanceof LongType || type instanceof SafeLongType;
  return a.constructor === b.constructor || (isLong(a) && isLong(b));
}

/** Checks if both are records, enums or fixed types, subclasses included. */
function isSameKind(a: NamedType, b: NamedType): boolean {
  return a.constructor === b.constructor ||
    [RecordType, EnumType, FixedType].some((kind) =>
      a instanceof kind && b instanceof kind
    );
}

/** Throws when more than one branch of a union has the name. */
function checkNameIsUnique(
  name: string,
  matches: (NamedType | undefined)[],
): void {
  if (matches.length > 1) {
    throw new Error(
      `Cannot tell which type of the union to read ${name} as: it is a name or an alias of ${
        matches.map((type) => type!.getFullName()).join(" and ")
      }.`,
    );
  }
}
