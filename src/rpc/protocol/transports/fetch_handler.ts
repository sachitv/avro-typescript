import { concatUint8Arrays } from "../../../internal/collections/array_utils.ts";
import type { MessageTransportOptions } from "../../definitions/protocol_definitions.ts";
import type { Protocol } from "../../protocol_core.ts";
import { AVRO_CONTENT_TYPE } from "./fetch.ts";

/** Options for a handler of HTTP requests. */
export interface FetchHandlerOptions
  extends Omit<MessageTransportOptions, "mode" | "framing"> {
  /**
   * Called with what goes wrong on the server: what a handler throws, a request
   * that cannot be read, or a response that does not fit its schema. It is not
   * called for an `RpcError` with an error that the message declares, or with a
   * string, as those are for the client. What it throws is ignored, as the client
   * has to get a response.
   */
  onError?: (error: Error, request: Request) => void;
}

/**
 * Creates a function that answers HTTP requests with the handlers of a protocol.
 * It fits `Deno.serve`, `Bun.serve`, and the `fetch` event of workers.
 *
 * ```ts ignore
 * Deno.serve(createFetchHandler(protocol));
 * ```
 *
 * The status is 200 for every Avro response, including errors. Otherwise it is
 * 405 if the method is not POST, 415 if the content type is not `avro/binary`,
 * and 400 if the request cannot be read.
 *
 * @param protocol The protocol, with a handler for each message.
 * @param options Configuration options.
 * @returns A function that returns the response to a request.
 */
export function createFetchHandler(
  protocol: Protocol,
  options: FetchHandlerOptions = {},
): (request: Request) => Promise<Response> {
  const { onError, ...listenerOptions } = options;
  const report = (error: Error, request: Request) => {
    try {
      onError?.(error, request);
    } catch {
      // From an event listener, this would end the whole server.
    }
  };
  return async (request) => {
    if (request.method !== "POST") {
      return new Response("Avro requests use the POST method.\n", {
        status: 405,
        headers: { allow: "POST" },
      });
    }
    // A page of another site can only send this type if the server permits it,
    // so this also protects servers that a browser can reach.
    const [contentType] = (request.headers.get("content-type") ?? "").split(
      ";",
    );
    if (contentType.trim().toLowerCase() !== AVRO_CONTENT_TYPE) {
      return new Response(`The content type must be ${AVRO_CONTENT_TYPE}.\n`, {
        status: 415,
      });
    }

    const chunks: Uint8Array[] = [];
    const listener = protocol.createListener({
      readable: request.body ?? new Blob().stream(),
      writable: {
        write(chunk) {
          chunks.push(chunk);
          return Promise.resolve();
        },
        close: () => Promise.resolve(),
      },
    }, listenerOptions);
    listener.addEventListener("error", (event) => {
      report(
        (event as ErrorEvent).error ?? (event as CustomEvent).detail,
        request,
      );
    });
    await listener.waitForClose();

    if (chunks.length === 0) {
      return new Response("The request is not a valid Avro request.\n", {
        status: 400,
      });
    }
    return new Response(concatUint8Arrays(chunks) as Uint8Array<ArrayBuffer>, {
      headers: { "content-type": AVRO_CONTENT_TYPE },
    });
  };
}
