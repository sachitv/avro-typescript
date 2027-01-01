import type { Type } from "../type.ts";
import type {
  CompiledReader,
  CompiledSyncReader,
  CompiledSyncRecordBlockReader,
  RecordReaderContext,
  RecordReaderStrategy,
} from "./record_reader_strategy.ts";
import { defaultReaderStrategy } from "./record_reader_strategy.ts";

/**
 * Cache for compiled record readers with support for recursive types.
 *
 * This class manages the cache slots (sync/async) and implements the placeholder
 * pattern that allows recursive record types to compile without infinite recursion.
 */
export class RecordReaderCache {
  #compiledSyncReader?: CompiledSyncReader;
  #compiledSyncRecordBlockReader?: CompiledSyncRecordBlockReader;
  #compiledSyncFieldReaders?: CompiledSyncReader[];
  #compiledReader?: CompiledReader;
  #strategy: RecordReaderStrategy;

  /**
   * Creates a cache backed by the supplied reader strategy.
   * @param strategy The strategy used to compile record readers.
   */
  constructor(strategy: RecordReaderStrategy = defaultReaderStrategy) {
    this.#strategy = strategy;
  }

  /** Returns the reader strategy backing this cache. */
  public getStrategy(): RecordReaderStrategy {
    return this.#strategy;
  }

  /** Clears all compiled reader slots. */
  public clear(): void {
    this.#compiledSyncReader = undefined;
    this.#compiledSyncRecordBlockReader = undefined;
    this.#compiledSyncFieldReaders = undefined;
    this.#compiledReader = undefined;
  }

  /**
   * Gets or compiles the async record reader for a field context.
   * @param context Ordered field metadata for the record.
   * @param getNestedReader Callback for resolving nested record readers.
   */
  public getOrCreateReader(
    context: RecordReaderContext,
    getNestedReader: (type: Type) => CompiledReader,
  ): CompiledReader {
    if (this.#compiledReader) {
      return this.#compiledReader;
    }

    // Support recursive record types by installing a placeholder before walking
    // field types; recursive references will see this function and avoid
    // infinite recursion during compilation.
    const impl: [CompiledReader | null] = [null];
    const placeholder: CompiledReader = (tap) => impl[0]!(tap);
    this.#compiledReader = placeholder;

    let actualReader: CompiledReader;
    try {
      const fieldReaders = context.fieldTypes.map((fieldType) =>
        this.#strategy.compileFieldReader(fieldType, getNestedReader)
      );
      actualReader = this.#strategy.assembleRecordReader(context, fieldReaders);
    } catch (error) {
      // Drops the placeholder with the rest, so that later calls compile again.
      this.clear();
      throw error;
    }

    this.#compiledReader = actualReader;
    impl[0] = actualReader;
    return actualReader;
  }

  /**
   * Gets or compiles the sync record reader for a field context.
   * @param context Ordered field metadata for the record.
   * @param getNestedReader Callback for resolving nested record readers.
   */
  public getOrCreateSyncReader(
    context: RecordReaderContext,
    getNestedReader: (type: Type) => CompiledSyncReader,
  ): CompiledSyncReader {
    if (this.#compiledSyncReader) {
      return this.#compiledSyncReader;
    }

    // Support recursive record types by installing a placeholder before walking
    // field types; recursive references will see this function and avoid
    // infinite recursion during compilation.
    const impl: [CompiledSyncReader | null] = [null];
    const placeholder: CompiledSyncReader = (tap) => impl[0]!(tap);
    this.#compiledSyncReader = placeholder;

    let fieldReaders: CompiledSyncReader[];
    let actualReader: CompiledSyncReader;
    try {
      fieldReaders = context.fieldTypes.map((fieldType) =>
        this.#strategy.compileSyncFieldReader(fieldType, getNestedReader)
      );
      actualReader = this.#strategy.assembleSyncRecordReader(
        context,
        fieldReaders,
      );
    } catch (error) {
      // Drops the placeholder with the rest, so that later calls compile again.
      this.clear();
      throw error;
    }

    impl[0] = actualReader;
    this.#compiledSyncFieldReaders = fieldReaders;
    this.#compiledSyncReader = actualReader;
    return actualReader;
  }

  /**
   * Returns the compiled sync reader, if there is one yet. Records look here
   * first, as building the context costs more than the lookup.
   */
  public get syncReader(): CompiledSyncReader | undefined {
    return this.#compiledSyncReader;
  }

  /**
   * Gets or creates a reader which fills a complete block of record values.
   * Custom strategies without a block hook retain their assembled scalar
   * reader semantics through the fallback loop.
   */
  public getOrCreateSyncRecordBlockReader(
    context: RecordReaderContext,
    getNestedReader: (type: Type) => CompiledSyncReader,
  ): CompiledSyncRecordBlockReader {
    if (this.#compiledSyncRecordBlockReader) {
      return this.#compiledSyncRecordBlockReader;
    }

    const scalarReader = this.getOrCreateSyncReader(context, getNestedReader);
    const fieldReaders = this.#compiledSyncFieldReaders;

    // Fall back to the scalar reader whenever the field readers are not yet
    // available. That happens if this method is re-entered while
    // getOrCreateSyncReader is still compiling — the compiled sync reader is a
    // recursion placeholder at that point and the field readers are not
    // assigned until assembly completes.
    const specialized = fieldReaders === undefined
      ? undefined
      : this.#strategy.assembleSyncRecordBlockReader?.(context, fieldReaders);

    const blockReader: CompiledSyncRecordBlockReader = specialized ??
      ((tap, result, startIndex, count) => {
        const end = startIndex + count;
        for (let i = startIndex; i < end; i++) {
          result[i] = scalarReader(tap) as Record<string, unknown>;
        }
      });

    // Only cache once the field readers were available; otherwise a reentrant
    // call would pin the fallback for the fully compiled record too.
    if (fieldReaders !== undefined) {
      this.#compiledSyncRecordBlockReader = blockReader;
    }
    return blockReader;
  }
}
