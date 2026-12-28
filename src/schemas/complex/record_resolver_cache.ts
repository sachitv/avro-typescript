import { type FieldMapping, RecordResolver } from "./record_resolver.ts";
import type { RecordField } from "./record_field.ts";
import type { RecordType } from "./record_type.ts";

/**
 * Keeps one resolver for each pair of a reader and a writer record. A record
 * that contains itself then refers back to its own resolver, instead of making
 * new ones without end.
 */
class RecordResolverCache {
  readonly #resolvers = new Map<RecordType, Map<RecordType, RecordResolver>>();
  /** All pairs in the order they were added. */
  readonly #pairs: [reader: RecordType, writer: RecordType][] = [];

  getOrCreate(
    reader: RecordType,
    writer: RecordType,
    readerFields: readonly RecordField[],
    mapFields: (mappings: FieldMapping[]) => void,
  ): RecordResolver {
    const existing = this.#resolvers.get(reader)?.get(writer);
    if (existing) {
      return existing;
    }

    const mappings: FieldMapping[] = [];
    const resolver = new RecordResolver(reader, mappings, readerFields);
    const pairsBefore = this.#pairs.length;
    this.#add(reader, writer, resolver);
    try {
      // The resolver is already in the cache, as the fields may need it.
      mapFields(mappings);
    } catch (error) {
      // Those added since may refer to this one, so they cannot be used either.
      // A union goes on with its next branch after an error.
      for (const [r, w] of this.#pairs.splice(pairsBefore)) {
        this.#resolvers.get(r)?.delete(w);
      }
      throw error;
    }
    return resolver;
  }

  #add(reader: RecordType, writer: RecordType, resolver: RecordResolver): void {
    let byWriter = this.#resolvers.get(reader);
    if (!byWriter) {
      byWriter = new Map();
      this.#resolvers.set(reader, byWriter);
    }
    byWriter.set(writer, resolver);
    this.#pairs.push([reader, writer]);
  }
}

/** Used until the outermost `createResolver` call of a record returns. */
let current: RecordResolverCache | undefined;

/**
 * Returns the resolver for a pair of records. Records inside another one share
 * the resolvers that were already made for it.
 *
 * @param reader The record type to read into.
 * @param writer The record type the data was written with.
 * @param readerFields The reader's fields, which the mappings refer to by index.
 * @param mapFields Fills in the field mappings of a new resolver.
 */
export function getRecordResolver(
  reader: RecordType,
  writer: RecordType,
  readerFields: readonly RecordField[],
  mapFields: (mappings: FieldMapping[]) => void,
): RecordResolver {
  if (current) {
    return current.getOrCreate(reader, writer, readerFields, mapFields);
  }
  current = new RecordResolverCache();
  try {
    return current.getOrCreate(reader, writer, readerFields, mapFields);
  } finally {
    current = undefined;
  }
}
