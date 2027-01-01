import { concatUint8Arrays } from "../../../internal/collections/array_utils.ts";
import type {
  FetchTransportOptions,
  StatelessTransportFactory,
} from "./transport_helpers.ts";

/** The content type of requests and responses. */
export const AVRO_CONTENT_TYPE = "avro/binary";

/**
 * Creates a stateless transport factory using the Fetch API.
 *
 * The request is sent when the writable side is closed, and the response can be
 * read when all of it has arrived. Closing fails if there is no response, or one
 * with a status that is not OK. An Avro server uses that status for errors too.
 * Cancelling the readable side stops a request that is still running.
 *
 * @param endpoint The URL to send requests to.
 * @param options Configuration options for the fetch transport.
 * @returns A factory function that creates a new transport for each request.
 */
export function createFetchTransport(
  endpoint: string | URL,
  options: FetchTransportOptions = {},
): StatelessTransportFactory {
  const url = typeof endpoint === "string" ? endpoint : endpoint.toString();

  async function exchange(
    request: Uint8Array,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const fetchFn = options.fetch ?? fetch;
    const init: RequestInit = { ...(options.init ?? {}) };
    const headers = new Headers(init.headers);
    new Headers(options.headers).forEach((value, name) =>
      headers.set(name, value)
    );
    if (!headers.has("content-type")) {
      headers.set("content-type", AVRO_CONTENT_TYPE);
    }
    init.method = options.method ?? init.method ?? "POST";
    init.headers = headers;
    // Not a stream: a browser only sends one over HTTP/2, and a server that
    // reads the whole request first would wait for its end forever.
    init.signal = init.signal ? AbortSignal.any([init.signal, signal]) : signal;
    init.body = request as Uint8Array<ArrayBuffer>;

    const response = await fetchFn(url, init);
    if (!response.ok) {
      // The status says more than why the rest could not be cancelled.
      await response.body?.cancel().catch(() => {});
      throw new Error(
        `The server responded with HTTP status ${response.status}.`,
      );
    }
    return new Uint8Array(await response.arrayBuffer());
  }

  return () => {
    const chunks: Uint8Array[] = [];
    const controller = new AbortController();
    let resolve!: (response: Uint8Array) => void;
    let reject!: (error: unknown) => void;
    const promise = new Promise<Uint8Array>((onDone, onError) => {
      resolve = onDone;
      reject = onError;
    });
    // Whoever closes the writable side gets the error, also without reading.
    promise.catch(() => {});
    return Promise.resolve({
      readable: new ReadableStream<Uint8Array>({
        async pull(stream) {
          stream.enqueue(await promise);
          stream.close();
        },
        cancel: (reason) => controller.abort(reason),
      }),
      writable: new WritableStream<Uint8Array>({
        write(chunk) {
          chunks.push(chunk);
        },
        async close() {
          try {
            resolve(
              await exchange(concatUint8Arrays(chunks), controller.signal),
            );
          } catch (error) {
            reject(error);
            throw error;
          }
        },
        abort: reject,
      }),
    });
  };
}
