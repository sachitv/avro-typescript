/**
 * An error that a server sends to a client as the result of a message.
 *
 * A handler throws it to fail with one of the errors that the message declares.
 * Calls throw it for every error that a server responds with.
 *
 * ```ts
 * import { RpcError } from "jsr:@sachitv/avro-typescript";
 *
 * throw new RpcError("org.example.NotFound", { sku: "ABC-123" });
 * ```
 */
export class RpcError extends Error {
  /** The name of this class. */
  override readonly name = "RpcError";
  /**
   * Which of the message's errors it is: the full name of a record, enum or
   * fixed, or the name of another type. It is `"string"` for an error that the
   * message does not declare, such as an `Error` that the handler threw.
   */
  readonly type: string;
  /** The value of the error. For the type `"string"` it is the text. */
  readonly data: unknown;

  /**
   * Creates an error.
   * @param type Which of the message's errors it is.
   * @param data The value of the error, as its schema says.
   */
  constructor(type: string, data: unknown) {
    super(describe(type, data));
    this.type = type;
    this.data = data;
  }
}

function describe(type: string, data: unknown): string {
  if (type === "string") {
    return String(data);
  }
  const message = (data as { message?: unknown } | null | undefined)?.message;
  return typeof message === "string" ? `${type}: ${message}` : type;
}
