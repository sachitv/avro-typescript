import type { UnionType } from "../../schemas/complex/union_type.ts";
import { safeStringify } from "../../schemas/json.ts";
import { RpcError } from "../definitions/rpc_error.ts";

/**
 * Converts what a handler threw to a value of the message's union of errors.
 * @param err What the handler threw: an `RpcError`, a wrapped value such as
 * `{ "org.example.NotFound": {} }`, or anything else.
 * @param errorType The union of the message's errors. Its first type is string.
 * @returns The value as it is if the message declares such an error, or else a
 * string that describes it.
 */
export function errorToPayload(err: unknown, errorType: UnionType): unknown {
  try {
    const value = err instanceof RpcError ? wrap(err) : err;
    return errorType.isValid(value) ? value : { string: describe(err) };
  } catch {
    // A handler can throw anything, also an object that throws when it is read.
    return { string: "unknown error" };
  }
}

function describe(err: unknown): string {
  if (typeof err === "string") {
    return err;
  }
  // The message is a string, unless somebody has changed it.
  return err instanceof Error ? String(err.message) : safeStringify(err).trim();
}

/** The opposite of {@link payloadToError}. */
function wrap({ type, data }: RpcError): unknown {
  // A union only has a value that is not wrapped for null.
  return type === "null" && data === null ? null : { [type]: data };
}

/**
 * Converts a value of a message's union of errors to an error to throw.
 * @param payload The value, wrapped in the name of its type.
 * @returns The error.
 */
export function payloadToError(payload: unknown): RpcError {
  const [[type, data]] = Object.entries(payload ?? { null: null });
  return new RpcError(type, data);
}
