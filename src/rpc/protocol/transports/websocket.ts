import type {
  BinaryDuplexLike,
  StatelessTransportFactory,
  WebSocketTransportOptions,
} from "./transport_helpers.ts";
import { extractBinary } from "./transport_helpers.ts";

/**
 * Creates a stateless transport factory using WebSockets.
 *
 * @param endpoint The WebSocket URL to connect to.
 * @param options Configuration options for the WebSocket transport.
 * @returns A factory function that creates a new transport for each request.
 */
export function createWebSocketTransport(
  endpoint: string | URL,
  options: WebSocketTransportOptions = {},
): StatelessTransportFactory {
  return async () => {
    const socket = options.socketFactory
      ? options.socketFactory()
      : new WebSocket(
        typeof endpoint === "string" ? endpoint : endpoint.toString(),
        options.protocols,
      );
    socket.binaryType = options.binaryType ?? "arraybuffer";
    const duplex = {
      readable: websocketReadable(socket),
      // A WebSocket cannot close one direction. The end of the writable side is
      // only that of the request, so the socket stays open for the response.
      // Cancelling the readable side closes it.
      writable: websocketWritable(socket, { close: () => {} }),
    };
    await waitForOpen(socket, options.connectTimeoutMs);
    return duplex;
  };
}

/**
 * Uses a WebSocket as one connection for many calls, on the client or the server.
 * It does not have to be open yet: what is written before that is sent later.
 *
 * Create this as soon as there is a socket, as earlier messages are lost.
 *
 * @param socket The WebSocket. Its `binaryType` is set to `arraybuffer`.
 * @param options `connectTimeoutMs` is how long the socket can take to open. By
 * default there is no limit, and not every runtime has its own.
 * @returns The connection, for `createEmitter` or `createListener`.
 */
export function createWebSocketDuplex(
  socket: WebSocket,
  options: Pick<WebSocketTransportOptions, "connectTimeoutMs"> = {},
): BinaryDuplexLike {
  socket.binaryType = "arraybuffer";
  return {
    readable: websocketReadable(socket),
    writable: websocketWritable(socket, options),
  };
}

function waitForOpen(socket: WebSocket, timeout?: number): Promise<void> {
  if (socket.readyState === WebSocket.OPEN) {
    return Promise.resolve();
  }
  if (socket.readyState !== WebSocket.CONNECTING) {
    return Promise.reject(new Error("WebSocket connection failed."));
  }
  return new Promise((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const cleanup = () => {
      socket.removeEventListener("open", handleOpen);
      socket.removeEventListener("error", handleFailure);
      socket.removeEventListener("close", handleFailure);
      clearTimeout(timer);
    };
    const handleOpen = () => {
      cleanup();
      resolve();
    };
    const handleFailure = () => {
      cleanup();
      reject(new Error("WebSocket connection failed."));
    };
    socket.addEventListener("open", handleOpen);
    socket.addEventListener("error", handleFailure);
    socket.addEventListener("close", handleFailure);
    if (timeout !== undefined) {
      timer = setTimeout(() => {
        cleanup();
        socket.close();
        reject(new Error("WebSocket connection timed out."));
      }, timeout);
    }
  });
}

function websocketReadable(socket: WebSocket): ReadableStream<Uint8Array> {
  let cleanup: () => void;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      if (socket.readyState === WebSocket.CLOSED) {
        // There are no more events.
        controller.close();
        return;
      }
      const handleMessage = (event: MessageEvent) => {
        try {
          controller.enqueue(extractBinary(event.data));
        } catch (err) {
          cleanup();
          controller.error(err);
          socket.close();
        }
      };
      const handleClose = () => {
        cleanup();
        controller.close();
      };
      // A close event follows, when the stream cannot be closed any more.
      const handleError = () => {
        cleanup();
        controller.error(new Error("WebSocket error."));
      };
      cleanup = () => {
        socket.removeEventListener("message", handleMessage);
        socket.removeEventListener("close", handleClose);
        socket.removeEventListener("error", handleError);
      };
      socket.addEventListener("message", handleMessage);
      socket.addEventListener("close", handleClose);
      socket.addEventListener("error", handleError);
    },
    cancel() {
      cleanup();
      socket.close();
    },
  });
}

function websocketWritable(
  socket: WebSocket,
  { connectTimeoutMs, close = () => socket.close() }: {
    connectTimeoutMs?: number;
    close?: () => void;
  },
): WritableStream<Uint8Array> {
  return new WritableStream<Uint8Array>({
    start: () => waitForOpen(socket, connectTimeoutMs),
    write(chunk) {
      if (socket.readyState !== WebSocket.OPEN) {
        throw new Error("WebSocket is not open.");
      }
      socket.send(chunk);
    },
    close,
    abort() {
      socket.close();
    },
  });
}
