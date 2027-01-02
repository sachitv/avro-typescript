/*
 * The ping of an emitter, and closing one when its calls are done, over a
 * transport for each request and over connections that stay open.
 */
import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  MessageHandler,
  MessageTransportOptions,
} from "../definitions/protocol_definitions.ts";
import { TestEmitter } from "../message_endpoint/test/test_utils.ts";
import { Protocol } from "../protocol_core.ts";
import { ReadBufferError } from "../../serialization/buffers/buffer_error.ts";
import { decodeCallRequestEnvelope } from "../protocol/wire_format/messages.ts";
import { getConnectionFraming } from "../protocol/connection_framing.ts";
import { MessageReader } from "../protocol/message_reader.ts";
import { createFetchTransport } from "../protocol/transports/fetch.ts";
import { createFetchHandler } from "../protocol/transports/fetch_handler.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { encodeHandshakeResponse } from "../protocol/wire_format/handshake.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";

const DEFINITION = {
  protocol: "P",
  messages: {
    get: { request: [{ name: "id", type: "int" }], response: "int" },
    log: { request: [], response: "null", "one-way": true },
  },
};
/** The same with another message, so that it has another hash. */
const LATER = {
  ...DEFINITION,
  messages: { ...DEFINITION.messages, more: { request: [], response: "null" } },
};

interface Setup {
  client: Protocol;
  server: Protocol;
  options?: MessageTransportOptions;
  /** When the server begins to answer. Defaults to at once. */
  ready?: Promise<void>;
}

/** Waits for longer than closing takes if nothing has to be waited for. */
const pause = () => new Promise((resolve) => setTimeout(resolve, 20));

/** Each connects a client to a server. `isOpen` tells if they still are. */
const TRANSPORTS = {
  async "over HTTP"({ client, server, options, ready }: Setup) {
    const handle = createFetchHandler(server, { onError: () => {} });
    const emitter = client.createEmitter(
      createFetchTransport("http://example.com/", {
        fetch: async (url, init) => {
          await ready;
          return await handle(new Request(url as string, init));
        },
      }),
      options,
    );
    return await Promise.resolve({ emitter, closed: Promise.resolve() });
  },
  "over a connection": (setup: Setup) => connect(setup),
  "over a connection with Netty framing": (setup: Setup) =>
    connect(setup, { framing: "netty" }),
};

async function connect(
  { client, server, options, ready }: Setup,
  both: MessageTransportOptions = {},
) {
  const pair = createInMemoryTransportPair();
  const emitter = client.createEmitter(await pair.clientFactory(), {
    ...both,
    ...options,
  });
  const listen = async () => {
    await ready;
    const listener = server.createListener(await pair.accept(), {
      ...both,
      mode: "stateful",
    });
    await listener.waitForClose();
  };
  return { emitter, closed: listen() };
}

/** Connects a client to a server that accepts it, and then sends some bytes. */
async function connectToBytes(
  client: Protocol,
  name: "standard" | "netty",
) {
  const pair = createInMemoryTransportPair();
  const emitter = client.createEmitter(await pair.clientFactory(), {
    framing: name,
  });
  emitter.addEventListener("error", () => {});
  const { readable, writable } = toBinaryDuplex(await pair.accept());
  const framing = getConnectionFraming({ framing: name });
  const reader = new MessageReader(readable, { framing });
  const send = (bytes: ArrayLike<number>, serial: number) =>
    writable.write(framing.frame(new Uint8Array(bytes), 8192, serial));
  /** Responds to the next request, and returns the name of its message. */
  const respond = async (bytes: ArrayLike<number>, expectHandshake = false) => {
    const { payload, serial = 0 } = (await reader.next())!;
    await send(bytes, serial);
    const { messageName } = await decodeCallRequestEnvelope(payload, {
      expectHandshake,
    });
    return messageName;
  };
  await respond(await encodeHandshakeResponse({ match: "BOTH" }), true);
  return { emitter, respond, send };
}

function createServer(get: MessageHandler, definition = DEFINITION) {
  return Protocol.create(definition as typeof DEFINITION).on("get", get);
}

for (const [name, start] of Object.entries(TRANSPORTS)) {
  describe(`an emitter ${name}`, () => {
    it("sends a ping, which calls no handler", async () => {
      for (const definition of [DEFINITION, LATER]) {
        const client = Protocol.create(DEFINITION);
        let handled = 0;
        const server = createServer(() => ++handled, definition);
        const { emitter } = await start({ client, server });
        assertEquals(await emitter.ping(), undefined);
        assertEquals(handled, 0);
        // It can also be between other calls.
        const results = await Promise.all([
          client.emit("get", { id: 1 }, emitter),
          emitter.ping(),
          client.emit("get", { id: 1 }, emitter),
        ]);
        assertEquals(results, [1, undefined, 2]);
        assertEquals(handled, 2);
        emitter.destroy();
      }
    });

    it("fails a ping that is stopped, or after it is destroyed", async () => {
      const client = Protocol.create(DEFINITION);
      const { emitter } = await start({
        client,
        server: createServer(() => 1),
      });
      const reason = new Error("stopped");
      await assertRejects(
        () => emitter.ping({ signal: AbortSignal.abort(reason) }),
        Error,
        "stopped",
      );
      emitter.destroy();
      await assertRejects(() => emitter.ping(), Error, "emitter destroyed");
    });

    it("waits for its calls when it is closed", async () => {
      const client = Protocol.create(DEFINITION);
      const handlers: (() => void)[] = [];
      const server = createServer(async (request) => {
        const { id } = request as { id: number };
        await new Promise<void>((resolve) => handlers[id] = resolve);
        if (id === 1) {
          throw new Error("no");
        }
        return id;
      });
      const { emitter, closed } = await start({ client, server });
      const events: string[] = [];
      emitter.addEventListener("eot", (event) => {
        events.push(`eot ${(event as CustomEvent).detail.pending}`);
      });
      const calls = [0, 1, 2].map((id) =>
        client.emit("get", { id }, emitter)
          .then((value) => events.push(`value ${value}`))
          .catch(() => events.push("error"))
      );
      while (handlers.length < 3) {
        await new Promise((resolve) => setTimeout(resolve));
      }
      const closing = emitter.close();
      await assertRejects(
        () => client.emit("get", { id: 4 }, emitter),
        Error,
        "emitter closed",
      );
      await assertRejects(() => emitter.ping(), Error, "emitter closed");
      for (const handler of handlers) {
        await pause();
        assert(!emitter.destroyed);
        handler();
        await Promise.race(calls.splice(0, 1));
      }
      await closing;
      assert(emitter.destroyed);
      assertEquals(events, ["value 0", "error", "value 2", "eot 0"]);
      // The server sees the end of the connection.
      await closed;
      // It can be done again.
      await emitter.close();
      assertEquals(events.length, 4);
    });

    it("waits for one-way calls when it is closed", async () => {
      const client = Protocol.create(DEFINITION);
      let handled = 0;
      const server = createServer(() => 1).on("log", () => {
        handled++;
      });
      let begin = () => {};
      const ready = new Promise<void>((resolve) => begin = resolve);
      const { emitter, closed } = await start({ client, server, ready });
      // The handshake is not done yet.
      const call = client.emit("log", {}, emitter);
      const closing = emitter.close();
      await pause();
      assert(!emitter.destroyed);
      begin();
      await closing;
      await call;
      await closed;
      assertEquals(handled, 1);
    });

    it("closes at once if it has no calls", async () => {
      const client = Protocol.create(DEFINITION);
      const { emitter } = await start({
        client,
        server: createServer(() => 1),
      });
      await emitter.close();
      assert(emitter.destroyed);
    });

    it("stops waiting when it is destroyed", async () => {
      const client = Protocol.create(DEFINITION);
      const server = createServer(() => new Promise(() => {}));
      const { emitter } = await start({ client, server });
      const call = assertRejects(
        () => client.emit("get", { id: 1 }, emitter),
        Error,
        "emitter destroyed",
      );
      const closing = emitter.close();
      emitter.destroy();
      await closing;
      await call;
    });
  });
}

describe("a ping", () => {
  const client = Protocol.create(DEFINITION);

  it("fails when there is no answer in time", async () => {
    const pair = createInMemoryTransportPair();
    for (const transport of [pair.clientFactory, await pair.clientFactory()]) {
      const emitter = client.createEmitter(transport, { requestTimeout: 10 });
      await assertRejects(() => emitter.ping(), DOMException, "10 ms");
      emitter.destroy();
    }
  });

  it("only needs the handshake of a response", async () => {
    // Apache's Python server sends nothing else for a message it does not know.
    const response = await encodeHandshakeResponse({ match: "BOTH" });
    const names: string[] = [];
    const emitter = client.createEmitter(createFetchTransport("http://e.com/", {
      fetch: async (url, init) => {
        const { readable } = toBinaryDuplex({
          readable: new Request(url as string, init).body!,
          writable: new WritableStream(),
        });
        const { payload } = (await new MessageReader(readable).next())!;
        const envelope = await decodeCallRequestEnvelope(payload, {
          expectHandshake: true,
        });
        names.push(envelope.messageName);
        return new Response(new Uint8Array(frameMessage(response)), {
          headers: { "content-type": "avro/binary" },
        });
      },
    }));
    await emitter.ping();
    // The specification has an empty name for it.
    assertEquals(names, [""]);
  });

  for (const framing of ["standard", "netty"] as const) {
    it(`takes an empty message with ${framing} framing`, async () => {
      const { emitter, respond } = await connectToBytes(client, framing);
      // Apache's Java server answers like this after the handshake.
      const results = Promise.all([
        client.emit("get", { id: 1 }, emitter),
        emitter.ping(),
        client.emit("get", { id: 2 }, emitter),
      ]);
      assertEquals(await respond([0, 0, 14]), "get");
      assertEquals(await respond([]), "");
      assertEquals(await respond([0, 0, 16]), "get");
      assertEquals(await results, [7, undefined, 8]);
      // Any other call needs a response that can be read.
      const call = assertRejects(
        () => client.emit("get", { id: 3 }, emitter),
        ReadBufferError,
      );
      await respond([]);
      await call;
      assert(emitter.destroyed);
    });
  }

  it("can be stopped while it waits, which does not affect the next", async () => {
    const { emitter, respond } = await connectToBytes(client, "standard");
    const controller = new AbortController();
    const ping = assertRejects(
      () => emitter.ping({ signal: controller.signal }),
      Error,
      "stopped",
    );
    await new Promise((resolve) => setTimeout(resolve));
    controller.abort(new Error("stopped"));
    await ping;
    const call = client.emit("get", { id: 1 }, emitter);
    // The response to the ping still comes, and before that to the call.
    await respond([]);
    await respond([0, 0, 14]);
    assertEquals(await call, 7);
    emitter.destroy();
  });

  it("does not take an empty message with the serial of no request", async () => {
    const { emitter, send } = await connectToBytes(client, "netty");
    const ping = assertRejects(() => emitter.ping(), ReadBufferError);
    await send([], 99);
    await ping;
    assert(emitter.destroyed);
  });

  it("fails when the server refuses the protocol", async () => {
    const response = await encodeHandshakeResponse({ match: "NONE" });
    const emitter = client.createEmitter(createFetchTransport("http://e.com/", {
      fetch: () =>
        Promise.resolve(
          new Response(new Uint8Array(frameMessage(response)), {
            headers: { "content-type": "avro/binary" },
          }),
        ),
    }));
    await assertRejects(() => emitter.ping(), Error, "did not accept");
  });
});

describe("an emitter that somebody else has written", () => {
  it("can be closed, but has no ping", async () => {
    const emitter = new TestEmitter(Protocol.create(DEFINITION));
    await assertRejects(() => emitter.ping(), Error, "cannot send a ping");
    await emitter.close();
    assert(emitter.destroyed);
  });
});
