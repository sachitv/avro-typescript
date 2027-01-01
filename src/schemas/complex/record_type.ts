import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import { NamedType } from "./named_type.ts";
import { namedTypeJSON, SchemaJSONScope } from "../schema_json_scope.ts";
import type { Resolver } from "../resolver.ts";
import type { JSONType, Type } from "../type.ts";
import type { ErrorHook } from "../error.ts";
import { type CheckedSyncWriter, getCodegen } from "../codegen/codegen.ts";
import type { ResolvedNames } from "./resolve_names.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";

// Re-export extracted modules for backward compatibility
export {
  RecordField,
  type RecordFieldOrder,
  type RecordFieldParams,
} from "./record_field.ts";
export { type FieldMapping, RecordResolver } from "./record_resolver.ts";
export {
  type CompiledSyncWriter,
  type CompiledWriter,
  CompiledWriterStrategy,
  defaultWriterStrategy,
  InterpretedWriterStrategy,
  type RecordWriterContext,
  type RecordWriterStrategy,
} from "./record_writer_strategy.ts";
export { RecordWriterCache } from "./record_writer_cache.ts";
export {
  type CompiledReader,
  CompiledReaderStrategy,
  type CompiledSyncReader,
  defaultReaderStrategy,
  InterpretedReaderStrategy,
  type RecordReaderContext,
  type RecordReaderStrategy,
} from "./record_reader_strategy.ts";
export { RecordReaderCache } from "./record_reader_cache.ts";

import {
  RecordField,
  type RecordFieldOrder,
  type RecordFieldParams,
} from "./record_field.ts";
import type { FieldMapping } from "./record_resolver.ts";
import { hasField } from "./has_field.ts";
import { RecordResolverCache } from "./record_resolver_cache.ts";
import {
  canCheckWhileWriting,
  checkedSyncRecordWriter,
  type CompiledSyncWriter,
  type CompiledWriter,
  type RecordWriterContext,
  type RecordWriterStrategy,
} from "./record_writer_strategy.ts";
import { defaultWriterStrategy } from "./record_writer_strategy.ts";
import { RecordWriterCache } from "./record_writer_cache.ts";
import type {
  CompiledReader,
  CompiledSyncReader,
  CompiledSyncRecordBlockReader,
  RecordReaderStrategy,
} from "./record_reader_strategy.ts";
import {
  compiledRecordReader,
  compiledSyncRecordBlockReader,
  compiledSyncRecordReader,
  defaultReaderStrategy,
} from "./record_reader_strategy.ts";
import { RecordReaderCache } from "./record_reader_cache.ts";

/**
 * Parameters for creating a RecordType.
 */
export interface RecordTypeParams extends ResolvedNames {
  /**
   * Fields can be provided eagerly as an array or lazily via a thunk (a
   * parameterless function returning the array). The lazy form lets schema
   * factories register the record under its name before constructing field
   * types, enabling recursive references to the record.
   */
  fields: RecordFieldParams[] | (() => RecordFieldParams[]);
  /**
   * Whether to validate values during write operations.
   *
   * When set to `false`, record writes may skip runtime type checks in hot
   * paths for performance. This is unsafe for untrusted inputs.
   */
  validate?: boolean;
  /**
   * Optional writer strategy for customizing how record writers are compiled.
   *
   * - \`CompiledWriterStrategy\` (default): Inlines primitive tap methods for performance.
   * - \`InterpretedWriterStrategy\`: Delegates to type.write() for simplicity.
   *
   * Custom strategies can be provided for instrumentation, debugging, or
   * alternative compilation approaches.
   */
  writerStrategy?: RecordWriterStrategy;
  /**
   * Optional reader strategy for customizing how record readers are compiled.
   *
   * - `CompiledReaderStrategy` (default): Inlines primitive tap methods for performance.
   * - `InterpretedReaderStrategy`: Delegates to type.read() for simplicity.
   */
  readerStrategy?: RecordReaderStrategy;
  /**
   * Whether the schema defines this as an `error`, which is a record that a
   * message of a protocol can fail with.
   */
  isError?: boolean;
}

/**
 * Avro \`record\` type supporting ordered fields, aliases, and schema evolution.
 */
export class RecordType extends NamedType<Record<string, unknown>> {
  /** Internal marker for structural record-type detection in hot paths. */
  static readonly __AVRO_RECORD_TYPE__ = true;

  #fields: RecordField[];
  #fieldNameToIndex: Map<string, number>;
  #fieldsThunk?: () => RecordFieldParams[];
  #writerCache: RecordWriterCache;
  #readerCache: RecordReaderCache;
  #fieldNames: string[];
  #fieldTypes: Type[];
  #fieldHasDefault: boolean[];
  #fieldDefaultGetters: Array<(() => unknown) | undefined>;
  readonly #isError: boolean;

  /**
   * Creates a new RecordType.
   * @param params The record type parameters.
   */
  constructor(params: RecordTypeParams) {
    const {
      fields,
      validate,
      writerStrategy,
      readerStrategy,
      isError = false,
      ...names
    } = params;
    super(names, validate ?? true);
    this.#isError = isError;

    this.#fields = [];
    this.#fieldNameToIndex = new Map();
    this.#fieldNames = [];
    this.#fieldTypes = [];
    this.#fieldHasDefault = [];
    this.#fieldDefaultGetters = [];
    this.#writerCache = new RecordWriterCache(
      writerStrategy ?? getCodegen()?.writerStrategy ?? defaultWriterStrategy,
    );
    this.#readerCache = new RecordReaderCache(
      readerStrategy ?? getCodegen()?.readerStrategy ?? defaultReaderStrategy,
    );

    if (typeof fields === "function") {
      // Defer field materialization until the first time the record is used.
      // This mirrors the classic Avro parsing strategy where named types are
      // registered before their fields are resolved, allowing recursive schemas.
      this.#fieldsThunk = fields;
    } else {
      this.#setFields(fields);
    }
  }

  /** Whether the schema defines this as an `error` and not a `record`. */
  public isError(): boolean {
    return this.#isError;
  }

  /**
   * Gets the writer strategy used by this record type.
   */
  public getWriterStrategy(): RecordWriterStrategy {
    return this.#writerCache.getStrategy();
  }

  /** Gets the reader strategy used by this record type. */
  public getReaderStrategy(): RecordReaderStrategy {
    return this.#readerCache.getStrategy();
  }

  /** Provides the assembled async reader to composite types. */
  public [compiledRecordReader](): CompiledReader {
    this.#ensureFields();
    return RecordType.#getReader(this);
  }

  /** Provides the assembled sync reader to composite types. */
  public [compiledSyncRecordReader](): CompiledSyncReader {
    this.#ensureFields();
    return RecordType.#getSyncReader(this);
  }

  /** Provides the writer that checks values to composite types. */
  public [checkedSyncRecordWriter](): CheckedSyncWriter {
    if (this.constructor !== RecordType) {
      return (tap, value) => this.writeSyncChecked(tap, value as never);
    }
    this.#ensureFields();
    return this.#getOrCreateCheckedSyncWriter();
  }

  /** Provides the internal fused block-reader capability to composite types. */
  public [compiledSyncRecordBlockReader](): CompiledSyncRecordBlockReader {
    if (this.constructor !== RecordType) {
      return (tap, result, start, count) => {
        for (let i = start; i < start + count; i++) {
          result[i] = this.readSync(tap);
        }
      };
    }
    this.#ensureFields();
    return this.#readerCache.getOrCreateSyncRecordBlockReader(
      {
        fieldNames: this.#fieldNames,
        fieldTypes: this.#fieldTypes,
      },
      (type) => RecordType.#getSyncReader(type),
    );
  }

  /**
   * Gets the fields of the record.
   */
  public getFields(): ReadonlyArray<RecordField> {
    this.#ensureFields();
    return this.#fields.slice();
  }

  /**
   * Gets a specific field by name.
   */
  public getField(name: string): RecordField | undefined {
    this.#ensureFields();
    const index = this.#fieldNameToIndex.get(name);
    if (index === undefined) {
      return undefined;
    }
    return this.#fields[index];
  }

  /**
   * Checks if the given value conforms to this record type. With an error hook
   * every invalid field is reported; without one, checking stops at the first.
   * @param value The value to check.
   * @param errorHook Optional error hook for validation errors.
   * @param path The current path in the schema for error reporting.
   * @returns True if the value is valid, false otherwise.
   */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    this.#ensureFields();
    if (!this.#isRecord(value)) {
      if (errorHook) {
        errorHook(path.slice(), value, this);
      }
      return false;
    }

    const record = value as Record<string, unknown>;

    let isValid = true;
    for (const field of this.#fields) {
      if (!this.#checkField(field, record, errorHook, path)) {
        if (!errorHook) {
          return false;
        }
        isValid = false;
      }
    }

    return isValid;
  }

  /**
   * Writes the record without runtime validation.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: Record<string, unknown>,
  ): Promise<void> {
    this.#ensureFields();
    const writer = this.#getOrCreateCompiledWriter(false);
    await writer(tap, value);
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: Record<string, unknown>,
  ): void {
    this.#ensureFields();
    this.#getOrCreateCheckedSyncWriter()(tap, value);
  }

  #getOrCreateCheckedSyncWriter(): CheckedSyncWriter {
    return this.#writerCache.checkedSyncWriter ??
      this.#writerCache.createCheckedSyncWriter(() => {
        const strategy = this.getWriterStrategy();
        return canCheckWhileWriting(strategy)
          ? strategy.assembleCheckedSyncRecordWriter(this.#writerContext(true))
          // A custom strategy decides for itself how to write fields. This is
          // `super.writeSyncChecked`, which the build for npm cannot translate
          // here: it moves private methods out of the class.
          : (tap, value) =>
            NamedType.prototype.writeSyncChecked.call(this, tap, value);
      });
  }

  #writerContext(validate: boolean): RecordWriterContext {
    return {
      fieldNames: this.#fieldNames,
      fieldTypes: this.#fieldTypes,
      fieldDefaultGetters: this.#fieldDefaultGetters,
      fieldHasDefault: this.#fieldHasDefault,
      validate,
      recordType: this,
      isRecord: this.#isRecord.bind(this),
    };
  }

  /**
   * Writes the record synchronously without runtime validation.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: Record<string, unknown>,
  ): void {
    this.#ensureFields();
    const writer = this.#writerCache.syncWriterUnchecked ??
      this.#getOrCreateCompiledSyncWriter(false);
    writer(tap, value);
  }

  #getOrCreateCompiledWriter(validate: boolean): CompiledWriter {
    this.#ensureFields();
    return this.#writerCache.getOrCreateWriter(
      validate,
      this.#writerContext(validate),
      (type, shouldValidate) => {
        if (RecordType.#isBuiltIn(type)) {
          return type.#getOrCreateCompiledWriter(shouldValidate);
        }
        return (tap, value) => {
          if (shouldValidate) {
            return type.write(tap, value as never);
          }
          return type.writeUnchecked(tap, value as never);
        };
      },
    );
  }

  #getOrCreateCompiledSyncWriter(validate: boolean): CompiledSyncWriter {
    this.#ensureFields();
    return this.#writerCache.getOrCreateSyncWriter(
      validate,
      this.#writerContext(validate),
      (type, shouldValidate) => {
        if (RecordType.#isBuiltIn(type)) {
          return type.#getOrCreateCompiledSyncWriter(shouldValidate);
        }
        return (tap, value) => {
          if (shouldValidate) {
            return type.writeSync(tap, value as never);
          }
          return type.writeSyncUnchecked(tap, value as never);
        };
      },
    );
  }

  /**
   * Reads a record value from the tap.
   * @param tap The readable tap to read from.
   * @returns The read record value.
   */
  public override async read(
    tap: ReadableTapLike,
  ): Promise<Record<string, unknown>> {
    this.#ensureFields();
    const reader = this.#getOrCreateCompiledReader();
    return (await reader(tap)) as Record<string, unknown>;
  }

  /**
   * Reads every field synchronously using each field type's sync reader.
   */
  public override readSync(tap: SyncReadableTapLike): Record<string, unknown> {
    this.#ensureFields();
    const reader = this.#readerCache.syncReader ??
      this.#getOrCreateCompiledSyncReader();
    return reader(tap) as Record<string, unknown>;
  }

  /**
   * Whether the compiled code can be used for a record inside another type. A
   * subclass may read and write in its own way, so its methods are called.
   */
  static #isBuiltIn(type: Type): type is RecordType {
    return type.constructor === RecordType;
  }

  static #getReader(type: Type): CompiledReader {
    return RecordType.#isBuiltIn(type)
      ? type.#getOrCreateCompiledReader()
      : (tap) => type.read(tap);
  }

  static #getSyncReader(type: Type): CompiledSyncReader {
    return RecordType.#isBuiltIn(type)
      ? type.#getOrCreateCompiledSyncReader()
      : (tap) => type.readSync(tap);
  }

  #getOrCreateCompiledReader(): CompiledReader {
    this.#ensureFields();
    return this.#readerCache.getOrCreateReader(
      {
        fieldNames: this.#fieldNames,
        fieldTypes: this.#fieldTypes,
      },
      (type) => RecordType.#getReader(type),
    );
  }

  #getOrCreateCompiledSyncReader(): CompiledSyncReader {
    this.#ensureFields();
    return this.#readerCache.getOrCreateSyncReader(
      {
        fieldNames: this.#fieldNames,
        fieldTypes: this.#fieldTypes,
      },
      (type) => RecordType.#getSyncReader(type),
    );
  }

  /**
   * Skips a record value in the tap.
   * @param tap The readable tap to skip in.
   */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    this.#ensureFields();
    for (const field of this.#fields) {
      await field.getType().skip(tap);
    }
  }

  /**
   * Skips all fields synchronously without materializing values.
   */
  public override skipSync(tap: SyncReadableTapLike): void {
    this.#ensureFields();
    for (const field of this.#fields) {
      field.getType().skipSync(tap);
    }
  }

  /**
   * Clones a record value, ensuring it conforms to the schema.
   * @param value The value to clone.
   * @returns The cloned record value.
   */
  public override cloneFromValue(value: unknown): Record<string, unknown> {
    this.#ensureFields();
    if (!this.#isRecord(value)) {
      throw new Error("Cannot clone non-record value.");
    }

    const recordValue = value as Record<string, unknown>;
    const result: Record<string, unknown> = {};
    for (const field of this.#fields) {
      this.#cloneField(field, recordValue, result);
    }
    return result;
  }

  /**
   * Encodes a record value as a JSON object, field by field in field order.
   */
  public override defaultToJSON(value: Record<string, unknown>): JSONType {
    this.#ensureFields();
    // fromEntries defines own properties, so a "__proto__" field stays a key.
    return Object.fromEntries(
      this.#fields.map((field) => [
        field.getName(),
        field.getType().defaultToJSON(value[field.getName()]),
      ]),
    );
  }

  /**
   * Reads a record default field by field. Fields it does not give are left
   * for {@link cloneFromValue} to fill in or reject.
   */
  public override defaultFromJSON(value: unknown): unknown {
    this.#ensureFields();
    if (!this.#isRecord(value)) {
      return value;
    }
    const record: Record<string, unknown> = { ...value };
    for (const field of this.#fields) {
      const name = field.getName();
      if (Object.hasOwn(record, name)) {
        record[name] = field.getType().defaultFromJSON(record[name]);
      }
    }
    return record;
  }

  /**
   * Compares two record values for ordering.
   * @param val1 The first record value.
   * @param val2 The second record value.
   * @returns A negative number if val1 < val2, zero if equal, positive if val1 > val2.
   */
  public override compare(
    val1: Record<string, unknown>,
    val2: Record<string, unknown>,
  ): number {
    this.#ensureFields();
    if (!this.#isRecord(val1) || !this.#isRecord(val2)) {
      throw new Error("Record comparison requires object values.");
    }

    for (const field of this.#fields) {
      const order = field.getOrder();
      if (order === "ignore") {
        continue;
      }

      const v1 = this.#getComparableValue(val1, field);
      const v2 = this.#getComparableValue(val2, field);
      let comparison = field.getType().compare(v1, v2);
      if (comparison !== 0) {
        if (order === "descending") {
          comparison = -comparison;
        }
        return comparison;
      }
    }

    return 0;
  }

  /**
   * Generates a random record value conforming to this schema.
   * @returns A random record value.
   */
  public override random(): Record<string, unknown> {
    this.#ensureFields();
    const result: Record<string, unknown> = {};
    for (const field of this.#fields) {
      result[field.getName()] = field.getType().random();
    }
    return result;
  }

  /**
   * Converts this record type to its JSON schema representation: its full
   * name and fields, or just its full name when the enclosing schema already
   * defines it (as for a field that refers back to the record itself).
   * @returns The JSON representation of the record type.
   */
  public override toJSON(): JSONType {
    return this.schemaJSON(new SchemaJSONScope());
  }

  /**
   * Returns the record's JSON schema within an enclosing schema, passing
   * `scope` on to the field types.
   * @internal Called by types on their children; use `toJSON()` instead.
   */
  public override schemaJSON(scope: SchemaJSONScope): JSONType {
    return namedTypeJSON(
      this,
      this.#isError ? "error" : "record",
      scope,
      () => {
        // Field types resolve names in this record's namespace, as when parsed.
        const enclosing = scope.namespace;
        scope.namespace = this.getNamespace();
        try {
          return { fields: this.fieldsJSON(scope) };
        } finally {
          scope.namespace = enclosing;
        }
      },
    );
  }

  /**
   * Returns the JSON of the fields alone, for the parameters of a message: those
   * are a record without a name.
   * @internal
   */
  public fieldsJSON(scope: SchemaJSONScope): JSONType[] {
    this.#ensureFields();
    return this.#fields.map((field) => this.#fieldJSON(field, scope));
  }

  #fieldDefaultJSON(field: RecordField): JSONType {
    try {
      return field.getType().defaultToJSON(field.getDefault());
    } catch (error) {
      throw new Error(
        `Cannot write the default of field '${this.getFullName()}.${field.getName()}' to schema JSON: ${
          (error as Error).message
        }`,
        { cause: error },
      );
    }
  }

  #fieldJSON(field: RecordField, scope: SchemaJSONScope): JSONType {
    const fieldJson: { [key: string]: JSONType } = {
      name: field.getName(),
      type: field.getType().schemaJSON(scope),
    };
    if (field.hasDefault()) {
      fieldJson.default = this.#fieldDefaultJSON(field);
    }
    const aliases = field.getAliases();
    if (aliases.length > 0) {
      fieldJson.aliases = aliases;
    }
    if (field.getOrder() !== "ascending") {
      fieldJson.order = field.getOrder();
    }
    return fieldJson;
  }

  /**
   * Matches two record values from the taps for comparison.
   * @param tap1 The first readable tap.
   * @param tap2 The second readable tap.
   * @returns A comparison result.
   */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    this.#ensureFields();
    for (const field of this.#fields) {
      const order = this.#getOrderValue(field.getOrder());
      const type = field.getType();
      if (order !== 0) {
        const result = (await type.match(tap1, tap2)) * order;
        if (result !== 0) {
          return result;
        }
      } else {
        await type.skip(tap1);
        await type.skip(tap2);
      }
    }
    return 0;
  }

  /**
   * Matches two buffers of serialized records synchronously, honoring field order.
   */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    this.#ensureFields();
    for (const field of this.#fields) {
      const order = this.#getOrderValue(field.getOrder());
      const type = field.getType();
      if (order !== 0) {
        const result = type.matchSync(tap1, tap2) * order;
        if (result !== 0) {
          return result;
        }
      } else {
        type.skipSync(tap1);
        type.skipSync(tap2);
      }
    }
    return 0;
  }

  #ensureFields(): void {
    if (this.#fieldsThunk) {
      const builder = this.#fieldsThunk;
      this.#fieldsThunk = undefined;
      try {
        this.#setFields(builder());
      } catch (error) {
        // Fail in the same way each time, not go on as a record without fields.
        this.#fieldsThunk = () => {
          throw error;
        };
        throw error;
      }
    }
  }

  #setFields(candidate: unknown): void {
    if (!Array.isArray(candidate)) {
      throw new Error("RecordType requires a fields array.");
    }

    this.#fields = [];
    this.#fieldNameToIndex.clear();
    this.#fieldNames = [];
    this.#fieldTypes = [];
    this.#fieldHasDefault = [];
    this.#fieldDefaultGetters = [];
    this.#writerCache.clear();
    this.#readerCache.clear();

    candidate.forEach((fieldParams) => {
      const field = new RecordField(fieldParams);
      const name = field.getName();
      if (this.#fieldNameToIndex.has(name)) {
        throw new Error(
          `Duplicate record field name: \`${name}\``,
        );
      }
      const type = field.getType();
      const hasDefault = field.hasDefault();
      this.#fieldNameToIndex.set(name, this.#fields.length);
      this.#fieldNames.push(name);
      this.#fieldTypes.push(type);
      this.#fieldHasDefault.push(hasDefault);
      this.#fieldDefaultGetters.push(
        hasDefault ? () => field.getDefault() : undefined,
      );
      this.#fields.push(field);
    });

    // Only now that all fields are known, as a default can contain this record.
    for (const getDefault of this.#fieldDefaultGetters) {
      getDefault?.();
    }
  }

  #getOrderValue(order: RecordFieldOrder): number {
    switch (order) {
      case "ascending":
        return 1;
      case "descending":
        return -1;
      case "ignore":
        return 0;
    }
  }

  /**
   * Creates a resolver for schema evolution from the writer type to this reader type.
   * @param writerType The writer type to resolve from.
   * @param resolvers The resolvers made so far, when this is part of another one.
   * @returns A resolver for reading writer data with this schema.
   */
  public override createResolver(
    writerType: Type,
    resolvers: RecordResolverCache = new RecordResolverCache(),
  ): Resolver {
    this.#ensureFields();
    if (!(writerType instanceof RecordType)) {
      return super.createResolver(writerType, resolvers);
    }

    const acceptableNames = new Set<string>([
      this.getFullName(),
      ...this.getAliases(),
    ]);

    if (!acceptableNames.has(writerType.getFullName())) {
      throw new Error(
        `Schema evolution not supported from writer type: ${writerType.getFullName()} to reader type: ${this.getFullName()}`,
      );
    }

    return resolvers.getOrCreate(
      this,
      writerType,
      this.#fields,
      (mappings) => this.#mapFields(writerType, mappings, resolvers),
    );
  }

  /** Adds how each field of the writer maps to the fields of this type. */
  #mapFields(
    writerType: RecordType,
    mappings: FieldMapping[],
    resolvers: RecordResolverCache,
  ): void {
    const readerFields = this.#fields;
    const writerFields = writerType.getFields();

    const readerNameToIndex = this.#indexNamesAndAliases();

    const assignedReaderIndexes = new Set<number>();

    writerFields.forEach((writerField) => {
      // Only the aliases of the reader count, not those of the writer. The
      // specification: "Aliases function by re-writing the writer's schema
      // using aliases from the reader's schema."
      const readerIndex = readerNameToIndex.get(writerField.getName());
      if (readerIndex === undefined) {
        mappings.push({
          readerIndex: -1,
          writerField,
        });
        return;
      }

      if (assignedReaderIndexes.has(readerIndex)) {
        throw new Error(
          `Multiple writer fields map to reader field: ${
            readerFields[readerIndex].getName()
          }`,
        );
      }

      const readerField = readerFields[readerIndex];
      const readerType = readerField.getType();
      const writerFieldType = writerField.getType();
      const resolver = readerType === writerFieldType
        ? undefined
        : readerType.createResolver(writerFieldType, resolvers);

      mappings.push({
        readerIndex,
        writerField,
        resolver,
      });

      assignedReaderIndexes.add(readerIndex);
    });

    readerFields.forEach((field, index) => {
      if (!assignedReaderIndexes.has(index) && !field.hasDefault()) {
        throw new Error(
          `Field '${field.getName()}' missing from writer schema and has no default.`,
        );
      }
    });
  }

  /**
   * Maps the names and aliases of the fields to their index.
   *
   * The specification says that aliases are "subject to the same uniqueness
   * constraints as names". That is only checked here, where aliases are used:
   * data written with such a schema can still be read without them.
   *
   * @throws Error when an alias is also a name or an alias of another field.
   */
  #indexNamesAndAliases(): Map<string, number> {
    const indexes = new Map(this.#fieldNameToIndex);
    this.#fields.forEach((field, index) => {
      for (const alias of field.getAliases()) {
        const other = indexes.get(alias);
        if (other !== undefined && other !== index) {
          throw new Error(
            `Alias ${alias} of field ${field.getName()} in ${this.getFullName()} is also a name or an alias of field ${
              this.#fieldNames[other]
            }.`,
          );
        }
        indexes.set(alias, index);
      }
    });
    return indexes;
  }

  #isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
  }

  #checkField(
    field: RecordField,
    record: Record<string, unknown>,
    errorHook: ErrorHook | undefined,
    path: string[],
  ): boolean {
    const name = field.getName();
    const hasValue = hasField(record, name);
    if (!hasValue) {
      if (!field.hasDefault()) {
        if (errorHook) {
          // Allocate path array only when reporting error
          errorHook([...path, name], undefined, this);
        }
        return false;
      }
      return true;
    }

    const fieldValue = record[name];
    // Optimization: Use push/pop instead of spread to avoid allocation during recursion
    if (errorHook) {
      path.push(name);
    }
    const valid = field.getType().check(fieldValue, errorHook, path);
    if (errorHook) {
      path.pop();
    }
    return valid;
  }

  #cloneField(
    field: RecordField,
    record: Record<string, unknown>,
    result: Record<string, unknown>,
  ): void {
    const name = field.getName();
    const hasValue = hasField(record, name);
    const fieldValue = hasValue ? record[name] : undefined;
    if (!hasValue) {
      if (!field.hasDefault()) {
        throw new Error(
          `Missing value for record field ${name} with no default.`,
        );
      }
    }
    // Define an own property so __proto__ never invokes the prototype setter.
    Object.defineProperty(result, name, {
      value: hasValue
        ? field.getType().cloneFromValue(fieldValue)
        : field.getDefault(),
      enumerable: true,
      configurable: true,
      writable: true,
    });
  }

  #getComparableValue(
    record: Record<string, unknown>,
    field: RecordField,
  ): unknown {
    const name = field.getName();
    const hasValue = hasField(record, name);
    const fieldValue = hasValue ? record[name] : undefined;
    if (hasValue) {
      return fieldValue;
    }
    if (field.hasDefault()) {
      return field.getDefault();
    }
    throw new Error(
      `Missing comparable value for field '${name}' with no default.`,
    );
  }
}
