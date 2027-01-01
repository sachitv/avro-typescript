/**
 * Turns header and option schemas into the writer and reader `Type`s that the
 * container parsers resolve records with.
 *
 * @module
 */

import {
  createType,
  type SchemaLike,
  type ValueOptions,
} from "../../type/create_type.ts";
import { Type } from "../../schemas/type.ts";
import { InvalidHeaderError } from "../container/errors.ts";

/**
 * Builds the writer type from the `avro.schema` metadata value parsed by the
 * header parser.
 *
 * @param schema The header's parsed schema.
 * @param options How values look in JavaScript.
 * @returns The writer type.
 * @throws InvalidHeaderError when the schema cannot be turned into a type,
 * with the original error as its `cause`.
 */
export function createWriterType(
  schema: unknown,
  options?: ValueOptions,
): Type {
  try {
    return createType(schema as SchemaLike, options);
  } catch (cause) {
    throw new InvalidHeaderError(
      `Invalid AVRO file header: invalid avro.schema: ${
        (cause as Error).message
      }`,
      { cause },
    );
  }
}

/**
 * Converts a `readerSchema` option to a reader `Type`. Accepts a `Type`, a type
 * name, schema JSON string, or schema object.
 *
 * @param schema The `readerSchema` option.
 * @param options How values look in JavaScript, unless it is a `Type`.
 * @returns The reader type.
 */
export function createReaderType(
  schema: unknown,
  options?: ValueOptions,
): Type {
  if (schema instanceof Type) {
    return schema;
  }

  if (typeof schema === "string") {
    const trimmed = schema.trim();
    if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
      const parsed = JSON.parse(trimmed);
      return createType(parsed, options);
    }
    return createType(schema, options);
  }

  return createType(schema as SchemaLike, options);
}
