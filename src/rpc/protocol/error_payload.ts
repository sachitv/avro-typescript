import type { UnionType } from "../../schemas/complex/union_type.ts";
import { safeStringify } from "../../schemas/json.ts";
import { RpcError } from "../definitions/rpc_error.ts";

/**
 * Converts what a handler threw to a value of the message's union of errors.
 * @param err What the handler threw: an `RpcError`, a wrapped value such as
 * `{ "org.example.NotFound": {} }`, or anything else.
 * @param errorType The union of the message's errors. Its first type is string.
 * @returns The value, or undefined if the message does not declare such an error.
 */
export function toDeclaredError(err: unknown, errorType: UnionType): unknown {
  try {
    const value = err instanceof RpcError ? wrap(err) : err;
    return errorType.isValid(value) ? value : undefined;
  } catch {
    // A handler can throw anything, also an object that throws when it is read.
    return undefined;
  }
}

/**
 * Describes anything that was thrown.
 * @param err What was thrown.
 * @returns The message of an error, or the value as text.
 */
export function describeError(err: unknown): string {
  try {
    if (typeof err === "string") {
      return err;
    }
    // An error can also come from another realm, such as a worker or a context of
    // `node:vm`. The message is a string, unless somebody has changed it.
    const isError = err instanceof Error ||
      Object.prototype.toString.call(err) === "[object Error]";
    return isError ? String((err as Error).message) : safeStringify(err).trim();
  } catch {
    return "unknown error";
  }
}

/**
 * Makes an error of anything that was thrown.
 * @param err What was thrown.
 * @returns The same if it is an error, or one that has it as its cause.
 */
export function toError(err: unknown): Error {
  try {
    if (err instanceof Error) {
      return err;
    }
  } catch {
    // A proxy can throw here.
  }
  return new Error(describeError(err), { cause: err });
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
