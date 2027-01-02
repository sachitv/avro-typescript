import { BaseType } from "../base_type.ts";
import type { ResolvedNames } from "./resolve_names.ts";

/**
 * Base class for Avro types that carry a schema name (`record`, `enum`, `fixed`).
 * Resolves the primary name, namespace, and aliases to fully qualified names.
 */
export abstract class NamedType<T = unknown> extends BaseType<T> {
  readonly #fullName: string;
  readonly #namespace: string;
  readonly #aliases: string[];

  /**
   * Creates a new NamedType.
   * @param resolvedNames The resolved names (full name, namespace, aliases).
   */
  protected constructor(resolvedNames: ResolvedNames, validate = true) {
    super(validate);
    this.#fullName = resolvedNames.fullName;
    this.#namespace = resolvedNames.namespace;
    this.#aliases = resolvedNames.aliases;
  }

  /**
   * Fully qualified schema name.
   */
  public getFullName(): string {
    return this.#fullName;
  }

  /**
   * Namespace associated with this type (empty string when unspecified).
   */
  public getNamespace(): string {
    return this.#namespace;
  }

  /**
   * Fully qualified aliases for this type.
   */
  public getAliases(): string[] {
    return this.#aliases.slice();
  }

  /**
   * Checks whether the provided name matches either the full name or any alias.
   * @param name The full name to check.
   * @param ignoreNamespaces Compare only the part of each name after its last
   * dot, as the specification does. Off by default.
   */
  public matchesName(name: string, ignoreNamespaces = false): boolean {
    if (!ignoreNamespaces) {
      return name === this.getFullName() || this.getAliases().includes(name);
    }
    const unqualified = unqualify(name);
    return [this.getFullName(), ...this.getAliases()].some((candidate) =>
      unqualify(candidate) === unqualified
    );
  }
}

/** Returns the part of a full name after its last dot. */
function unqualify(name: string): string {
  return name.slice(name.lastIndexOf(".") + 1);
}
