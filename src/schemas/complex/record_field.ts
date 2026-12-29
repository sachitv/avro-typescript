import { isValidName } from "./resolve_names.ts";
import { Type } from "../type.ts";

/**
 * Returns the internalized (string-table) copy of a string.
 *
 * Field names are used as property keys on every decoded record. V8 keyed
 * stores and loads only stay on the fast inline-cache path when the key is an
 * internalized string; names built at runtime (template literals, concat,
 * network input) are not internalized and made record reads measurably slower
 * (~1.5x on wide records). Round-tripping the name through a property key
 * yields the canonical internalized copy, matching the always-interned names
 * that source literals and JSON.parse produce.
 */
export function internString(value: string): string {
  return Object.keys({ [value]: null })[0]!;
}

/**
 * Specifies the sort order for record fields.
 */
export type RecordFieldOrder = "ascending" | "descending" | "ignore";

/**
 * Parameters for defining a record field.
 */
export interface RecordFieldParams {
  /** The name of the field. */
  name: string;
  /** The type of the field. */
  type: Type;
  /** Optional aliases for the field. */
  aliases?: string[];
  /** Optional ordering for the field. */
  order?: RecordFieldOrder;
  /** Optional default value for the field. */
  default?: unknown;
}

/**
 * Represents a field in an Avro record type.
 */
export class RecordField {
  #name: string;
  #type: Type;
  #aliases: string[];
  #order: RecordFieldOrder;
  #hasDefault: boolean;
  #defaultJSON: unknown;
  #defaultValue: unknown;
  #isDefaultRead = false;

  /**
   * Constructs a new RecordField instance.
   */
  constructor(params: RecordFieldParams) {
    const { name, type, aliases = [], order = "ascending" } = params;

    if (typeof name !== "string" || !isValidName(name)) {
      throw new Error(`Invalid record field name: ${name}`);
    }
    if (!(type instanceof Type)) {
      throw new Error(`Invalid field type for ${name}`);
    }

    if (!RecordField.#isValidOrder(order)) {
      throw new Error(`Invalid record field order: ${order}`);
    }

    this.#name = internString(name);
    this.#type = type;
    this.#order = order;

    if (!Array.isArray(aliases)) {
      throw new Error(`Invalid record field aliases: ${aliases}`);
    }

    const aliasSet = new Set<string>();
    const resolvedAliases: string[] = [];
    for (const alias of aliases) {
      // Any string will do: an alias can stand for a name that is not valid.
      if (typeof alias !== "string") {
        throw new Error(`Invalid record field alias: ${alias}`);
      }
      if (!aliasSet.has(alias)) {
        aliasSet.add(alias);
        resolvedAliases.push(alias);
      }
    }
    this.#aliases = resolvedAliases;

    this.#hasDefault = params.default !== undefined;
    this.#defaultJSON = params.default;
  }

  /**
   * Gets the name of the field.
   */
  public getName(): string {
    return this.#name;
  }

  /**
   * Gets the type of the field.
   */
  public getType(): Type {
    return this.#type;
  }

  /**
   * Gets the aliases of the field.
   */
  public getAliases(): string[] {
    return this.#aliases.slice();
  }

  /**
   * Gets the order of the field.
   */
  public getOrder(): RecordFieldOrder {
    return this.#order;
  }

  /**
   * Returns true if the field has a default value.
   */
  public hasDefault(): boolean {
    return this.#hasDefault;
  }

  /**
   * Gets the default value for the field.
   *
   * It is read on first use, as it can contain the record that the field is
   * part of, and so need the other fields of that record.
   * @returns The default value.
   * @throws Error if the field has no default, or if its type refuses it.
   */
  public getDefault(): unknown {
    if (!this.#hasDefault) {
      throw new Error(`Field '${this.#name}' has no default.`);
    }
    if (!this.#isDefaultRead) {
      this.#defaultValue = this.#type.cloneFromValue(
        this.#type.defaultFromJSON(this.#defaultJSON),
      );
      this.#isDefaultRead = true;
    }
    return this.#type.cloneFromValue(this.#defaultValue);
  }

  /**
   * Checks if the given name matches the field name or any of its aliases.
   * @param name The name to check.
   * @returns True if the name matches, false otherwise.
   */
  public nameMatches(name: string): boolean {
    return name === this.#name || this.#aliases.includes(name);
  }

  static #isValidOrder(order: string): order is RecordFieldOrder {
    return order === "ascending" || order === "descending" ||
      order === "ignore";
  }
}
