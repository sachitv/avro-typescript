import { createType } from "../../src/mod.ts";
import type { SchemaLike } from "../../src/type/create_type.ts";
import avsc from "npm:avsc@5.7.9";
// The newest avro-js that loads: 1.12.2 needs underscore but no longer lists it as
// a dependency. Its library code is the same as that of 1.12.1.
import avrojs from "npm:avro-js@1.12.1";
import { Buffer } from "node:buffer";

/** Identifies which Avro library implementation to benchmark. */
export type BenchmarkLibrary = "avro-typescript" | "avsc" | "avro-js";
type AvscSchema = Parameters<typeof avsc.Type.forSchema>[0];

/**
 * Abstraction for benchmarking serialization/deserialization across libraries.
 */
export interface SerializationTarget<TRecord> {
  /** Unique identifier for the library being benchmarked. */
  id: BenchmarkLibrary;
  /** Human-readable label for benchmark output. */
  label: string;
  /** Transforms input record before serialization (e.g., for library-specific formats). */
  prepareInput(record: TRecord): TRecord;
  /** Serializes a record to Avro binary format. */
  serialize(record: TRecord): Uint8Array;
  /** Deserializes Avro binary data back to a record. */
  deserialize(payload: Uint8Array): unknown;
}

/**
 * Per-library overrides for benchmark configuration.
 */
export type SerializationOverrides<TRecord> = {
  prepareInput?: (record: TRecord) => TRecord;
};

/**
 * Creates serialization targets for all supported Avro libraries.
 * @param schema The Avro schema to use for serialization.
 * @param overrides Optional per-library configuration overrides.
 * @returns Array of serialization targets for benchmarking.
 */
export function createSerializationTargets<TRecord>(
  schema: SchemaLike,
  overrides?: Partial<
    Record<BenchmarkLibrary, SerializationOverrides<TRecord>>
  >,
): SerializationTarget<TRecord>[] {
  const avroType = createType(schema);
  const avscSchema = schema as AvscSchema;
  const avscType = avsc.Type.forSchema(avscSchema);
  const avroJsType = avrojs.parse(schema as Parameters<typeof avrojs.parse>[0]);

  return [
    {
      id: "avro-typescript",
      label: "avro-typescript",
      prepareInput: overrides?.["avro-typescript"]?.prepareInput ??
        ((record: TRecord) => record),
      serialize: (record) => new Uint8Array(avroType.toSyncBuffer(record)),
      deserialize: (payload) => {
        // `fromSyncBuffer` reads a whole ArrayBuffer. A copy here would count as
        // time of the library, so a view of a larger buffer is a mistake.
        if (payload.byteLength !== payload.buffer.byteLength) {
          throw new Error("The payload needs a buffer of its own.");
        }
        return avroType.fromSyncBuffer(payload.buffer as ArrayBuffer);
      },
    },
    {
      id: "avsc",
      label: "avsc",
      prepareInput: overrides?.avsc?.prepareInput ??
        ((record: TRecord) => record),
      serialize: (record) => normalizeToUint8Array(avscType.toBuffer(record)),
      deserialize: (payload) => avscType.fromBuffer(viewAsBuffer(payload)),
    },
    {
      id: "avro-js",
      label: "avro-js",
      prepareInput: overrides?.["avro-js"]?.prepareInput ??
        ((record: TRecord) => record),
      serialize: (record) => normalizeToUint8Array(avroJsType.toBuffer(record)),
      deserialize: (payload) => avroJsType.fromBuffer(viewAsBuffer(payload)),
    },
  ];
}

function normalizeToUint8Array(buffer: Uint8Array | Buffer): Uint8Array {
  if (Buffer.isBuffer(buffer)) {
    return new Uint8Array(buffer.buffer, buffer.byteOffset, buffer.byteLength);
  }
  return buffer;
}

/** Does not copy, as `Buffer.from(payload)` would. */
function viewAsBuffer(payload: Uint8Array): Buffer {
  return Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
}
