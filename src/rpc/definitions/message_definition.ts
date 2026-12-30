import {
  createType,
  type CreateTypeOptions,
  type SchemaLike,
  type SchemaObject,
} from "../../type/create_type.ts";
import { safeStringify } from "../../schemas/json.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { NullType } from "../../schemas/primitive/null_type.ts";
import type { RecordFieldParams } from "../../schemas/complex/record_field.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import type { UnionType } from "../../schemas/complex/union_type.ts";
import type { Type } from "../../schemas/type.ts";
import type { MessageDefinition } from "./protocol_definitions.ts";

/**
 * Schema-aware representation of an Avro RPC message definition including
 * request, response, and error types.
 */
export class Message {
  /** The name of the message. */
  readonly name: string;
  /** Optional documentation for the message. */
  readonly doc?: string;
  /** The record type representing the request parameters. */
  readonly requestType: RecordType;
  /** The type returned by the message (if not one-way). */
  readonly responseType: Type;
  /** The union type of possible errors. */
  readonly errorType: UnionType;
  /** Whether the message is one-way (no response). */
  readonly oneWay: boolean;

  /**
   * Creates a new Message definition.
   * @param name The name of the message.
   * @param attrs The message attributes from the protocol definition.
   * @param opts Options for creating types (namespace, registry).
   */
  constructor(
    name: string,
    attrs: MessageDefinition,
    opts: CreateTypeOptions = {},
  ) {
    this.name = name;
    this.doc = attrs.doc;
    this.requestType = createRequestType(name, attrs.request, opts);

    if (!attrs.response) {
      throw new Error("missing response");
    }
    this.responseType = createType(attrs.response, opts);

    const errors = attrs.errors ? attrs.errors.slice() : [];
    errors.unshift("string");
    this.errorType = createType(errors, opts) as UnionType;

    this.oneWay = !!attrs["one-way"];
    if (this.oneWay) {
      if (!(this.responseType instanceof NullType)) {
        throw new Error("one-way messages must return 'null'");
      }
      if (this.errorType.getTypes().length > 1) {
        throw new Error("one-way messages cannot declare errors");
      }
    }
  }

  /**
   * Converts the message definition back to a JSON-compatible object.
   */
  toJSON(): Record<string, unknown> {
    const json: Record<string, unknown> = {
      request: extractRequestFields(this.requestType),
      response: this.responseType.toJSON(),
    };
    if (this.doc) {
      json.doc = this.doc;
    }
    if (this.oneWay) {
      json["one-way"] = true;
    }
    const errors = this.errorType.toJSON();
    if (Array.isArray(errors) && errors.length > 1) {
      json.errors = errors.slice(1);
    }
    return json;
  }
}

/**
 * Makes a record of a message's parameters. The specification: "A request
 * parameter list is processed equivalently to an anonymous record." So its name
 * is not registered as that of a type.
 */
function createRequestType(
  name: string,
  parameters: unknown,
  opts: CreateTypeOptions,
): RecordType {
  if (!Array.isArray(parameters)) {
    throw new Error(`The request of message ${name} must be an array.`);
  }
  const names = resolveNames({ name, namespace: opts.namespace });
  const parameterOpts: CreateTypeOptions = {
    ...opts,
    namespace: names.namespace,
    registry: opts.registry ?? new Map<string, Type>(),
  };
  return new RecordType({
    ...names,
    fields: () =>
      parameters.map((parameter) =>
        createParameter(name, parameter, parameterOpts)
      ),
    validate: opts.validate,
    writerStrategy: opts.writerStrategy,
  });
}

function createParameter(
  messageName: string,
  parameter: SchemaObject | null,
  opts: CreateTypeOptions,
): RecordFieldParams {
  if (!parameter?.type) {
    throw new Error(
      `A parameter of message ${messageName} has no type: ${
        safeStringify(parameter)
      }`,
    );
  }
  const { name, aliases, order } = parameter;
  return {
    name,
    type: createType(parameter.type as SchemaLike, opts),
    aliases,
    order,
    default: parameter.default,
  } as RecordFieldParams;
}

function extractRequestFields(requestType: RecordType): unknown[] {
  const json = requestType.toJSON() as Record<string, unknown>;
  return json.fields as unknown[];
}
