import { type FieldMapping, RecordResolver } from "./record_resolver.ts";
import type { RecordField } from "./record_field.ts";
import type { RecordType } from "./record_type.ts";

/** Options for resolving a writer's schema against a reader's schema. */
export interface ResolverOptions {
  /**
   * Match the names of records, enums and fixed types, and their aliases, by
   * their unqualified name, so that `a.User` and `b.User` match, as the Avro
   * specification says for names, but not for aliases. Off by default: this
   * library compares full names, a deliberate deviation, as types that only
   * share a short name are often not the same type. In a union, a branch with
   * the full name is still preferred.
   */
  ignoreNamespaces?: boolean;
  /**
   * In a reader's union, use the writer's own type if it is there, before types
   * that it can be promoted to. So an `int` read into `["float", "int"]` stays
   * an `int`. Off by default: the Avro specification takes the first type that
   * matches, and counts a promotion as a match, which makes it a `float`. Avro's
   * libraries for Java, C++ and C# do look for the same type first.
   */
  preferSameType?: boolean;
}

/**
 * Makes the cache for the options of a file reader.
 * @returns A cache, or undefined if all options are off, as none is needed then.
 * @internal
 */
export function createResolverCache(
  options?: ResolverOptions,
): RecordResolverCache | undefined {
  return options?.ignoreNamespaces || options?.preferSameType
    ? new RecordResolverCache(options)
    : undefined;
}

/**
 * Keeps one resolver for each pair of a reader and a writer record. A record
 * that contains itself then refers back to its own resolver, instead of making
 * new ones without end. A pair that does not fit is kept as its error, as unions
 * go on after one and may come to the same pair many times.
 *
 * The outermost record makes a cache, and each type passes it on to the types
 * it contains. To choose options, make one and give it to `createResolver()`. It
 * can be used for more than one resolver, and keeps all their types in memory.
 */
export class RecordResolverCache {
  readonly #ignoreNamespaces: boolean;
  readonly #preferSameType: boolean;
  readonly #resolvers = new Map<
    RecordType,
    Map<RecordType, RecordResolver | Error>
  >();
  /** All pairs with a resolver, in the order they were added. */
  readonly #pairs: [reader: RecordType, writer: RecordType][] = [];

  /**
   * Creates an empty cache.
   * @param options How the resolvers that use this cache match schemas.
   */
  constructor(options?: ResolverOptions) {
    this.#ignoreNamespaces = options?.ignoreNamespaces ?? false;
    this.#preferSameType = options?.preferSameType ?? false;
  }

  /**
   * Whether names of records, enums and fixed types match without their
   * namespace. It cannot change, as the resolvers kept here depend on it. See
   * {@link ResolverOptions.ignoreNamespaces}.
   */
  get ignoreNamespaces(): boolean {
    return this.#ignoreNamespaces;
  }

  /**
   * Whether a union tries the writer's own type first. It cannot change either.
   * See {@link ResolverOptions.preferSameType}.
   */
  get preferSameType(): boolean {
    return this.#preferSameType;
  }

  /**
   * Returns the resolver for a pair of records, making it if there is none yet.
   *
   * @param reader The record type to read into.
   * @param writer The record type the data was written with.
   * @param readerFields The reader's fields, which the mappings refer to by index.
   * @param mapFields Fills in the field mappings of a new resolver. When it
   * throws, that resolver and all those added since are removed again.
   * @throws The error of `mapFields`, also when asked for the same pair again.
   */
  getOrCreate(
    reader: RecordType,
    writer: RecordType,
    readerFields: readonly RecordField[],
    mapFields: (mappings: FieldMapping[]) => void,
  ): RecordResolver {
    const existing = this.#resolvers.get(reader)?.get(writer);
    if (existing instanceof Error) {
      throw existing;
    }
    if (existing) {
      return existing;
    }

    const mappings: FieldMapping[] = [];
    const resolver = new RecordResolver(reader, mappings, readerFields);
    const pairsBefore = this.#pairs.length;
    this.#set(reader, writer, resolver);
    this.#pairs.push([reader, writer]);
    try {
      // The resolver is already in the cache, as the fields may need it.
      mapFields(mappings);
    } catch (error) {
      // Those added since may refer to this one, so they cannot be used either.
      // A union goes on with its next branch after an error.
      for (const [r, w] of this.#pairs.splice(pairsBefore)) {
        this.#resolvers.get(r)?.delete(w);
      }
      // A pair that failed always will: the pairs it is part of were taken to
      // fit. Only running out of stack depends on where it is asked for.
      if (error instanceof Error && !(error instanceof RangeError)) {
        this.#set(reader, writer, error);
      }
      throw error;
    }
    return resolver;
  }

  #set(
    reader: RecordType,
    writer: RecordType,
    result: RecordResolver | Error,
  ): void {
    let byWriter = this.#resolvers.get(reader);
    if (!byWriter) {
      byWriter = new Map();
      this.#resolvers.set(reader, byWriter);
    }
    byWriter.set(writer, result);
  }
}
