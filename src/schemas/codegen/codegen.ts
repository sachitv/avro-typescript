import type { DirectSyncWritableTap } from "../../serialization/direct_writable_tap_sync.ts";
import type { FieldMapping } from "../complex/record_resolver.ts";
import type { RecordField } from "../complex/record_field.ts";
import type {
  CompiledSyncReader,
  RecordReaderStrategy,
} from "../complex/record_reader_strategy.ts";
import type { RecordWriterStrategy } from "../complex/record_writer_strategy.ts";
import type { UnionType } from "../complex/union_type.ts";

/**
 * Checks a value while writing it, like `Type.writeSyncChecked`: the
 * ValidationError it throws only says that the value is invalid, not where.
 */
export type CheckedSyncWriter = (
  tap: DirectSyncWritableTap,
  value: unknown,
) => void;

/**
 * Makes code for one schema at a time, which runs faster than code that all
 * schemas share. Each method returns undefined when the runtime does not allow
 * that, and the caller then uses the shared code.
 */
export interface Codegen {
  /** Reads records, for those that are not given a strategy. */
  readonly readerStrategy: RecordReaderStrategy;
  /** Writes records, for those that are not given a strategy. */
  readonly writerStrategy: RecordWriterStrategy;
  /** Makes the reader of a union. */
  unionReader(type: UnionType): CompiledSyncReader | undefined;
  /** Makes the writer of a union that checks values. */
  unionWriter(type: UnionType): CheckedSyncWriter | undefined;
  /** Makes a reader for records written with another schema. */
  recordResolver(
    mappings: readonly FieldMapping[],
    readerFields: readonly RecordField[],
  ): CompiledSyncReader | undefined;
}

let registered: Codegen | undefined;

/**
 * Sets what makes the code of types from now on, or turns it off.
 *
 * The package's main entry point registers the one in `function_codegen.ts`.
 * Nothing else imports that module, so an application that only imports the
 * `no-codegen` entry point does not contain it.
 */
export function registerCodegen(codegen: Codegen | undefined): void {
  registered = codegen;
}

/** Returns what makes the code of types, if anything is registered. */
export function getCodegen(): Codegen | undefined {
  return registered;
}
