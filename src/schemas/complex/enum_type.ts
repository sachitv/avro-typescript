import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";
import { Resolver } from "../resolver.ts";
import type { JSONType, Type } from "../type.ts";
import { NamedType } from "./named_type.ts";
import type { RecordResolverCache } from "./record_resolver_cache.ts";
import { namedTypeJSON, SchemaJSONScope } from "../schema_json_scope.ts";
import { isValidName, type ResolvedNames } from "./resolve_names.ts";
import { type ErrorHook, throwInvalidError } from "../error.ts";

/**
 * Parameters for creating an EnumType.
 */
export interface EnumTypeParams extends ResolvedNames {
  /** The allowed symbols for the enum. */
  symbols: string[];
  /** Optional default value. */
  default?: string;
  /** Whether to validate during writes. Defaults to true. */
  validate?: boolean;
}

/**
 * Avro enum type implemented in TypeScript.
 * Values are represented as strings selected from the provided symbol set.
 */
export class EnumType extends NamedType<string> {
  readonly #symbols: string[];
  readonly #indices: Map<string, number>;
  readonly #default?: string;

  /**
   * Creates a new EnumType.
   * @param params The enum type parameters.
   */
  constructor(params: EnumTypeParams) {
    if (!(Array.isArray(params.symbols)) || params.symbols.length === 0) {
      throw new Error("EnumType requires a non-empty symbols array.");
    }

    const { symbols, default: defaultValue, ...nameInfo } = params;
    super(nameInfo, params.validate ?? true);
    this.#symbols = symbols.slice();
    this.#indices = new Map<string, number>();

    this.#symbols.forEach((symbol, index) => {
      if (!isValidName(symbol)) {
        throw new Error(`Invalid enum symbol: ${symbol}`);
      }
      if (this.#indices.has(symbol)) {
        throw new Error(`Duplicate enum symbol: ${symbol}`);
      }
      this.#indices.set(symbol, index);
    });

    if (defaultValue !== undefined) {
      if (!this.#symbols.includes(defaultValue)) {
        throw new Error("Default value must be a member of the symbols array.");
      }
      this.#default = defaultValue;
    }
  }

  /**
   * Gets the symbols allowed in this enum.
   */
  public getSymbols(): string[] {
    return this.#symbols.slice();
  }

  /**
   * Gets the default value, if any.
   */
  public getDefault(): string | undefined {
    return this.#default;
  }

  /**
   * Validates if the value is a valid enum symbol.
   * @param value The value to check.
   * @param errorHook Optional error hook for validation errors.
   * @param path The current path in the schema.
   * @returns True if the value is a valid enum symbol, false otherwise.
   */
  public override check(
    value: unknown,
    errorHook?: ErrorHook,
    path: string[] = [],
  ): boolean {
    const isValid = typeof value === "string" && this.#indices.has(value);
    if (!isValid && errorHook) {
      errorHook(path.slice(), value, this);
    }
    return isValid;
  }

  /**
   * Writes enum value without type validation.
   * Still validates that the symbol exists to avoid undefined behavior.
   */
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: string,
  ): Promise<void> {
    const index = this.#indices.get(value);
    if (index === undefined) {
      throwInvalidError([], value, this);
    }
    await tap.writeInt(index);
  }

  /** Writes the value, checking it on the way. See {@link Type.writeSyncChecked}. */
  public override writeSyncChecked(
    tap: DirectSyncWritableTap,
    value: string,
  ): void {
    // This looks the value up, so it finds an invalid one by itself.
    this.writeSyncUnchecked(tap, value);
  }

  /**
   * Writes enum value without type validation synchronously.
   * Still validates that the symbol exists to avoid undefined behavior.
   */
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: string,
  ): void {
    const index = this.#indices.get(value);
    if (index === undefined) {
      throwInvalidError([], value, this);
    }
    tap.writeInt(index);
  }

  /**
   * Skips the enum value in the tap.
   */
  public override async skip(tap: ReadableTapLike): Promise<void> {
    await tap.skipInt();
  }

  /**
   * Advances the sync tap past a stored enum index.
   */
  public override skipSync(tap: SyncReadableTapLike): void {
    tap.skipInt();
  }

  /**
   * Reads the enum value from the tap.
   */
  public override async read(tap: ReadableTapLike): Promise<string> {
    const index = await tap.readInt();
    const symbol = this.#symbols[index];
    if (symbol === undefined) {
      throw new Error(`Invalid enum index ${index} for ${this.getFullName()}`);
    }
    return symbol;
  }

  /**
   * Reads an enum index synchronously and returns the matching symbol.
   */
  public override readSync(tap: SyncReadableTapLike): string {
    const index = tap.readInt();
    const symbol = this.#symbols[index];
    if (symbol === undefined) {
      throw new Error(`Invalid enum index ${index} for ${this.getFullName()}`);
    }
    return symbol;
  }

  /** Clones a value into a string. */
  public override cloneFromValue(value: unknown): string {
    if (!this.check(value)) {
      throwInvalidError([], value, this);
    }
    return value as string;
  }

  /** Compares two strings. */
  public override compare(val1: string, val2: string): number {
    const i1 = this.#indices.get(val1);
    const i2 = this.#indices.get(val2);
    if (i1 === undefined || i2 === undefined) {
      throw new Error("Cannot compare values not present in the enum.");
    }
    return i1 - i2;
  }

  /**
   * Generates a random symbol from the enum.
   */
  public override random(): string {
    const idx = Math.floor(Math.random() * this.#symbols.length);
    return this.#symbols[idx];
  }

  /**
   * Returns the JSON schema of the enum type: its full name, symbols, and
   * default when it has one, or just its full name when the enclosing schema
   * already defines it. Writers embed this in file headers, so it must parse
   * back to the same type.
   */
  public override toJSON(): JSONType {
    return this.schemaJSON(new SchemaJSONScope());
  }

  /**
   * Returns the enum's JSON schema within an enclosing schema.
   * @internal Called by types on their children; use `toJSON()` instead.
   */
  public override schemaJSON(scope: SchemaJSONScope): JSONType {
    return namedTypeJSON(this, "enum", scope, () => {
      const json: { [key: string]: JSONType } = {
        symbols: this.#symbols.slice(),
      };
      if (this.#default !== undefined) {
        json.default = this.#default;
      }
      return json;
    });
  }

  /**
   * Compares two encoded enum values for equality.
   */
  public override async match(
    tap1: ReadableTapLike,
    tap2: ReadableTapLike,
  ): Promise<number> {
    return await tap1.matchInt(tap2);
  }

  /**
   * Compares the enum indices stored in two sync taps.
   */
  public override matchSync(
    tap1: SyncReadableTapLike,
    tap2: SyncReadableTapLike,
  ): number {
    return tap1.matchInt(tap2);
  }

  /**
   * Creates a resolver for schema evolution between enum types.
   */
  public override createResolver(
    writerType: Type,
    resolvers?: RecordResolverCache,
  ): Resolver {
    if (!(writerType instanceof EnumType)) {
      return super.createResolver(writerType, resolvers);
    }

    const ignoreNamespaces = resolvers?.ignoreNamespaces ?? false;
    if (!this.matchesName(writerType.getFullName(), ignoreNamespaces)) {
      throw new Error(
        `Schema evolution not supported from writer type: ${writerType.getFullName()} to reader type: ${this.getFullName()}`,
      );
    }

    return new EnumResolver(this, writerType);
  }
}

/**
 * Reads an enum that was written with other symbols. As the specification says:
 * "if the writer's symbol is not present in the reader's enum and the reader
 * has a default value, then that value is used, otherwise an error is
 * signalled." So only values with such a symbol fail, not the whole schema.
 */
class EnumResolver extends Resolver<string> {
  readonly #reader: EnumType;
  readonly #writer: EnumType;
  readonly #symbols: Set<string>;

  constructor(reader: EnumType, writer: EnumType) {
    super(reader);
    this.#reader = reader;
    this.#writer = writer;
    this.#symbols = new Set(reader.getSymbols());
  }

  public override async read(tap: ReadableTapLike): Promise<string> {
    return this.#resolve(await this.#writer.read(tap));
  }

  public override readSync(tap: SyncReadableTapLike): string {
    return this.#resolve(this.#writer.readSync(tap));
  }

  #resolve(symbol: string): string {
    if (this.#symbols.has(symbol)) {
      return symbol;
    }
    const defaultSymbol = this.#reader.getDefault();
    if (defaultSymbol === undefined) {
      throw new Error(
        `Symbol ${symbol} is not in the reader's enum ${this.#reader.getFullName()}, which has no default.`,
      );
    }
    return defaultSymbol;
  }
}
