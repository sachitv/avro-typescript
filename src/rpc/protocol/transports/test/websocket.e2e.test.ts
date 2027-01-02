import { assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { RpcError } from "../../../definitions/rpc_error.ts";
import { discoverProtocol } from "../../../discovery.ts";
import { Protocol } from "../../../protocol_core.ts";
import {
  createWebSocketDuplex,
  createWebSocketTransport,
} from "../websocket.ts";

/**
 * One end of a connection. As with a real WebSocket, closing it ends both
 * directions: what the other end sends after that is lost.
 */
class LinkedSocket extends EventTarget {
  readyState: number = WebSocket.OPEN;
  binaryType = "arraybuffer";
  peer!: LinkedSocket;

  send(data: Uint8Array): void {
    const copy = data.slice().buffer;
    queueMicrotask(() => {
      if (this.peer.readyState === WebSocket.OPEN) {
        this.peer.dispatchEvent(new MessageEvent("message", { data: copy }));
      }
    });
  }

  close(): void {
    for (const socket of [this, this.peer]) {
      if (socket.readyState === WebSocket.OPEN) {
        socket.readyState = WebSocket.CLOSING;
        queueMicrotask(() => {
          socket.readyState = WebSocket.CLOSED;
          socket.dispatchEvent(new Event("close"));
        });
      }
    }
  }
}

const wait = (ms = 0) => new Promise((resolve) => setTimeout(resolve, ms));

function createProtocol(responseType = "int") {
  return Protocol.create({
    protocol: "org.example.Slow",
    messages: {
      twice: { request: [{ name: "n", type: "int" }], response: responseType },
      notify: { request: [], response: "null", "one-way": true },
    },
  });
}

/** A server with slow handlers, which leaves it to the client to disconnect. */
function startServer({ delay = 5 } = {}) {
  const protocol = createProtocol();
  const handled: string[] = [];
  protocol.on("twice", async (request) => {
    await wait(delay);
    handled.push("twice");
    const { n } = request as { n: number };
    if (n < 0) {
      throw new RpcError("string", "negative");
    }
    return n * 2;
  });
  protocol.on("notify", async () => {
    await wait(delay);
    handled.push("notify");
  });
  const sockets: LinkedSocket[] = [];
  const errors: unknown[] = [];
  const transport = createWebSocketTransport("ws://localhost", {
    socketFactory: () => {
      const client = new LinkedSocket();
      const server = new LinkedSocket();
      client.peer = server;
      server.peer = client;
      sockets.push(client);
      const listener = protocol.createListener(
        createWebSocketDuplex(server as unknown as WebSocket),
        { mode: "stateful" },
      );
      listener.addEventListener("error", (event) => errors.push(event));
      return client as unknown as WebSocket;
    },
  });
  /** Checks that nothing stays open, and returns how many sockets there were. */
  const closed = async () => {
    await wait(1);
    assertEquals(
      sockets.map((socket) => socket.readyState),
      sockets.map(() => WebSocket.CLOSED),
    );
    assertEquals(errors, []);
    return sockets.length;
  };
  return { closed, handled, sockets, transport };
}

describe("a WebSocket for each call", () => {
  it("waits for a response that takes some time, and then closes", async () => {
    const { closed, transport } = startServer();
    const protocol = createProtocol();
    const emitter = protocol.createEmitter(transport);
    assertEquals(await protocol.emit("twice", { n: 2 }, emitter), 4);
    assertEquals(await closed(), 1);
    assertEquals(
      await Promise.all(
        [3, 4].map((n) => protocol.emit("twice", { n }, emitter)),
      ),
      [6, 8],
    );
    assertEquals(await closed(), 3);
  });

  it("closes each one when the protocol has to be sent", async () => {
    const { closed, transport } = startServer();
    const protocol = createProtocol("long");
    const emitter = protocol.createEmitter(transport);
    assertEquals(await protocol.emit("twice", { n: 2 }, emitter), 4n);
    assertEquals(await closed(), 2);
  });

  it("closes after an error of the server", async () => {
    const { closed, transport } = startServer();
    const protocol = createProtocol();
    const emitter = protocol.createEmitter(transport);
    await assertRejects(
      () => protocol.emit("twice", { n: -1 }, emitter),
      RpcError,
      "negative",
    );
    assertEquals(await closed(), 1);
  });

  it("closes after a one-way message, which is handled", async () => {
    const { closed, handled, transport } = startServer();
    const protocol = createProtocol();
    const emitter = protocol.createEmitter(transport);
    await protocol.emit("notify", {}, emitter);
    assertEquals(handled, ["notify"]);
    assertEquals(await closed(), 1);
  });

  it("closes when the call is stopped", async () => {
    const { sockets, transport } = startServer({ delay: 30 });
    const protocol = createProtocol();
    const emitter = protocol.createEmitter(transport, { requestTimeout: 5 });
    await assertRejects(
      () => protocol.emit("twice", { n: 2 }, emitter),
      DOMException,
      "longer than 5 ms",
    );
    await wait(1);
    assertEquals(sockets[0].readyState, WebSocket.CLOSED);
    await wait(40);
  });

  it("closes after discovering a protocol", async () => {
    const { closed, transport } = startServer();
    const protocol = await discoverProtocol(transport);
    assertEquals(protocol.hashKey, createProtocol().hashKey);
    assertEquals(await closed(), 1);
  });
});
