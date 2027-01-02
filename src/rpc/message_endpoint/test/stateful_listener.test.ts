import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  MessageTransportOptions,
  ProtocolDefinition,
  ProtocolHandlerContext,
} from "../../definitions/protocol_definitions.ts";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { createType } from "../../../type/create_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { MessageReader } from "../../protocol/message_reader.ts";
import { MessageWriter } from "../../protocol/message_writer.ts";
import { toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import { createInMemoryTransportPair } from "../../protocol/transports/in_memory.ts";
import {
  type BinaryDuplex,
  type BinaryDuplexLike,
  toBinaryDuplex,
} from "../../protocol/transports/transport_helpers.ts";
import {
  encodeHandshakeRequest,
  type HandshakeRequestInit,
  readHandshakeResponseFromTap,
} from "../../protocol/wire_format/handshake.ts";
import {
  type CallRequestEnvelope,
  decodeCallRequestEnvelope,
  decodeCallResponse,
  encodeCallRequest,
} from "../../protocol/wire_format/messages.ts";
import { Protocol } from "../../protocol_core.ts";
import { StatefulListener } from "../stateful_listener.ts";

const INT = createType("int");
const ERRORS = createType(["string"]) as UnionType;

const definition: ProtocolDefinition = {
  protocol: "Counter",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
    notify: {
      request: [{ name: "n", type: "int" }],
      response: "null",
      "one-way": true,
    },
  },
};

// The same, but here notify is not one-way.
const otherDefinition: ProtocolDefinition = {
  protocol: "Counter",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
    notify: { request: [{ name: "n", type: "int" }], response: "null" },
  },
};

type Handler = (n: number, context: ProtocolHandlerContext) => unknown;

function metadataWithId(id: number): CallRequestEnvelope["metadata"] {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, id);
  return new Map([["id", bytes]]);
}

function createServer(handlers: Record<string, Handler>, def = definition) {
  const protocol = Protocol.create(def);
  for (const [name, handler] of Object.entries(handlers)) {
    protocol.on(
      name,
      (request, _listener, context) =>
        handler((request as { n: number }).n, context!),
    );
  }
  return protocol;
}

async function startListener(
  handlers: Record<string, Handler>,
  options: MessageTransportOptions = {},
  def = definition,
  wrapServer?: (duplex: BinaryDuplex) => BinaryDuplexLike,
) {
  const protocol = createServer(handlers, def);
  const { clientFactory, accept } = createInMemoryTransportPair();
  const rawClient = await clientFactory();
  const server = toBinaryDuplex(await accept());
  const listener = new StatefulListener(
    protocol,
    wrapServer ? wrapServer(server) : server,
    options,
    Protocol.create,
  );
  const errors: Error[] = [];
  const handshakes: string[] = [];
  listener.addEventListener(
    "handshake",
    (e) => handshakes.push((e as CustomEvent).detail.response.match),
  );
  let pending: number | undefined;
  listener.addEventListener(
    "error",
    (e) => errors.push((e as ErrorEvent).error),
  );
  listener.addEventListener(
    "eot",
    (e) => pending = (e as CustomEvent).detail.pending,
  );
  const client = toBinaryDuplex(rawClient);
  const reader = new MessageReader(client.readable);
  const writer = new MessageWriter(client.writable, 2048);
  const read = async () => {
    const message = await reader.next();
    return message ? toArrayBuffer(message.payload) : null;
  };
  const write = (message: Uint8Array) => writer.write(message);
  const handshake: HandshakeRequestInit = {
    clientHash: protocol.getHashBytes(),
    clientProtocol: null,
    serverHash: protocol.getHashBytes(),
  };
  const readHandshake = async () =>
    await readHandshakeResponseFromTap(new ReadableTap((await read())!));
  const connect = async (init: HandshakeRequestInit = handshake) => {
    await write(await encodeHandshakeRequest(init));
    return await readHandshake();
  };
  const request = async (
    messageName: string,
    n: number,
    metadata: CallRequestEnvelope["metadata"] = metadataWithId(n),
    withHandshake?: HandshakeRequestInit,
  ) =>
    await write(
      await encodeCallRequest({
        handshake: withHandshake,
        metadata,
        messageName,
        request: n,
        requestType: INT,
      }),
    );
  const response = async (expectHandshake = false) =>
    await decodeCallResponse((await read())!, {
      responseType: INT,
      errorType: ERRORS,
      expectHandshake,
    });
  const finish = async () => {
    await client.writable.close();
    await listener.waitForClose();
  };
  return {
    connect,
    errors,
    finish,
    handshake,
    handshakes,
    listener,
    pending: () => pending,
    read,
    readHandshake,
    request,
    response,
    write,
  };
}

describe("StatefulListener", () => {
  it("answers a handshake without a request, and makes the ids after it positive", async () => {
    const conn = await startListener({ twice: (n) => n * 2 });
    assertEquals(
      (await conn.connect({
        ...conn.handshake,
        clientHash: new Uint8Array(16),
      })).match,
      "NONE",
    );
    assertEquals((await conn.connect()).match, "BOTH");
    await conn.request("twice", 3, metadataWithId(-7));
    const reply = await conn.response();
    assertEquals([reply.metadata, reply.payload], [metadataWithId(7), 6]);
    await conn.finish();
    assertEquals(conn.errors, []);
    assertEquals(conn.handshakes, ["NONE", "BOTH"]);
    assertEquals(conn.pending(), 0);
  });

  it("answers a handshake with a request in one message, and keeps the ids", async () => {
    const seen: number[] = [];
    const conn = await startListener({
      twice: (n) => {
        seen.push(n);
        return n * 2;
      },
    });
    const unknown = {
      ...conn.handshake,
      clientHash: new Uint8Array(16),
    };
    await conn.request("twice", 1, metadataWithId(1), unknown);
    assertEquals((await conn.readHandshake()).match, "NONE");
    assertEquals(seen, []);
    await conn.request(
      "twice",
      3,
      metadataWithId(-7),
      conn.handshake,
    );
    const first = await conn.response(true);
    assertEquals(
      [first.handshake?.match, first.metadata, first.payload],
      ["BOTH", metadataWithId(-7), 6],
    );
    await conn.request("twice", 4, metadataWithId(4));
    assertEquals(await conn.response(), {
      handshake: undefined,
      metadata: metadataWithId(4),
      isError: false,
      payload: 8,
    });
    assertEquals(seen, [3, 4]);
    await conn.finish();
    assertEquals(conn.errors, []);
    assertEquals(conn.handshakes, ["NONE", "BOTH"]);
    assertEquals(conn.pending(), 0);
  });

  it("leaves the first message to a decoder that the caller has", async () => {
    const decoded: number[] = [];
    const rejected = await startListener({}, {
      requestDecoder: (buffer) => {
        decoded.push(buffer.byteLength);
        return Promise.reject(new Error("refused"));
      },
    });
    const handshake = await encodeHandshakeRequest(rejected.handshake);
    await rejected.write(handshake);
    await rejected.listener.waitForClose();
    assertEquals([decoded, rejected.errors.map((error) => error.message)], [
      [handshake.length],
      ["refused"],
    ]);
    const missing = await startListener({}, {
      requestDecoder: (buffer) =>
        decodeCallRequestEnvelope(buffer, { expectHandshake: false }),
    });
    await missing.request("twice", 1);
    await missing.listener.waitForClose();
    assertEquals(missing.errors.map((error) => error.message), [
      "missing handshake request",
    ]);
    await missing.finish();
  });

  it("sends nothing for a one-way message, by the server or the client protocol", async () => {
    for (const byClient of [false, true]) {
      const seen: number[] = [];
      const clientProtocol = Protocol.create(definition);
      const conn = await startListener(
        {
          notify: (n) => {
            seen.push(n);
          },
          twice: (n) => n * 2,
        },
        {},
        byClient ? otherDefinition : definition,
      );
      if (byClient) {
        await conn.connect({
          clientHash: clientProtocol.getHashBytes(),
          clientProtocol: clientProtocol.toString(),
          serverHash: conn.handshake.serverHash,
        });
      } else {
        await conn.connect();
      }
      if (!byClient) {
        await conn.request("missing", 2);
        const unknown = await conn.response();
        assertEquals(unknown.isError, true);
        assertEquals(unknown.payload, {
          string: "unsupported message: missing",
        });
      }
      await conn.request("notify", 1);
      await conn.request("twice", 3);
      const reply = await conn.response();
      assertEquals([reply.metadata, reply.payload], [metadataWithId(3), 6]);
      assertEquals(seen, [1]);
      assertEquals(
        conn.errors.map((error) => error.message),
        byClient ? [] : [
          "unsupported message: missing",
        ],
      );
      await conn.finish();
    }
  });

  it("answers requests without an id in the order of the requests", async () => {
    const releases: Record<number, () => void> = {};
    let started = () => {};
    const allStarted = new Promise<void>((resolve) => started = resolve);
    let count = 0;
    const conn = await startListener({
      twice: (n) =>
        new Promise<number>((resolve) => {
          releases[n] = () => resolve(n);
          if (++count === 3) {
            started();
          }
        }),
    });
    await conn.connect();
    await conn.request("twice", 1, new Map());
    await conn.request("twice", 2, new Map([["id", new Uint8Array(3)]]));
    await conn.request("twice", 3, metadataWithId(3));
    await allStarted;
    releases[3]();
    assertEquals((await conn.response()).payload, 3);
    releases[2]();
    releases[1]();
    assertEquals((await conn.response()).payload, 1);
    assertEquals((await conn.response()).payload, 2);
    await conn.finish();
  });

  it("answers active requests before closing, or aborts them without waiting", async () => {
    for (const noWait of [false, true]) {
      let release = () => {};
      let started = () => {};
      const startedPromise = new Promise<void>((resolve) => started = resolve);
      let signal: AbortSignal | undefined;
      const conn = await startListener({
        twice: (_n, context) => {
          signal = context.signal;
          started();
          return noWait
            ? new Promise(() => {})
            : new Promise<number>((resolve) => release = () => resolve(4));
        },
      });
      await conn.connect();
      await conn.request("twice", 1);
      await startedPromise;
      if (noWait) {
        conn.listener.destroy(true);
      } else {
        conn.listener.destroy();
      }
      assertEquals(signal?.aborted, noWait);
      if (noWait) {
        const reply = await conn.response();
        assertEquals(reply.isError, true);
        assertEquals(reply.payload, { string: "listener destroyed" });
      } else {
        release();
        assertEquals((await conn.response()).payload, 4);
      }
      await conn.finish();
      assertEquals(
        conn.errors.map((error) => error.message),
        noWait ? ["listener destroyed"] : [],
      );
    }
  });

  it("closes the connection when a response cannot be written", async () => {
    let broken = false;
    const conn = await startListener(
      { twice: (n) => n * 2 },
      {},
      definition,
      (server) => ({
        readable: server.readable,
        writable: {
          write: (chunk: Uint8Array) =>
            broken
              ? Promise.reject(new Error("broken pipe"))
              : server.writable.write(chunk),
          close: () => server.writable.close(),
        },
      }),
    );
    await conn.connect();
    broken = true;
    await conn.request("twice", 1);
    await conn.listener.waitForClose();
    assertEquals(conn.errors.map((error) => error.message), ["broken pipe"]);
    assertEquals(await conn.read(), null);
    await conn.finish();
  });

  it("closes the connection when a request is invalid or too large", async () => {
    for (
      const [options, first, message] of [
        [
          {},
          false,
          "Operation exceeds buffer bounds. offset=0, size=16, bufferLength=1",
        ],
        [
          { maxRequestSize: 200 },
          true,
          "message too large: 201 bytes (max: 200)",
        ],
      ] as const
    ) {
      const conn = await startListener({}, options);
      if (first) {
        await conn.connect();
        await conn.write(new Uint8Array(201));
      } else {
        await conn.write(new Uint8Array([2]));
      }
      await conn.listener.waitForClose();
      assertEquals(conn.errors.map((error) => error.message), [message]);
      await conn.finish();
    }
  });

  it("times out a request", async () => {
    const conn = await startListener({
      twice: () => new Promise(() => {}),
    }, { requestTimeout: 20 });
    await conn.connect();
    await conn.request("twice", 1);
    const reply = await conn.response();
    assertEquals(reply.isError, true);
    assertEquals(reply.payload, { string: "request timeout" });
    assertEquals(conn.errors.map((error) => error.message), [
      "request timeout",
    ]);
    await conn.finish();
  });

  it("limits active requests to 100", async () => {
    const releases: (() => void)[] = [];
    let reach100 = () => {};
    let reach101 = () => {};
    const p100 = new Promise<void>((resolve) => reach100 = resolve);
    const p101 = new Promise<void>((resolve) => reach101 = resolve);
    let reads = 0;
    const conn = await startListener(
      {
        twice: () =>
          new Promise<number>((resolve) => {
            releases.push(() => resolve(1));
            if (releases.length === 100) {
              reach100();
            } else if (releases.length === 101) {
              reach101();
            }
          }),
      },
      {},
      definition,
      (server) => ({
        readable: {
          read: async () => {
            const chunk = await server.readable.read();
            if (chunk) {
              reads++;
            }
            return chunk;
          },
        },
        writable: server.writable,
      }),
    );
    await conn.connect();
    reads = 0;
    for (let n = 1; n <= 101; n++) {
      await conn.request("twice", n);
    }
    await p100;
    assertEquals([releases.length, reads], [100, 100]);
    releases[0]();
    await p101;
    assertEquals([releases.length, reads], [101, 101]);
    conn.listener.destroy(true);
    await conn.finish();
  });

  it("closes without an error when the client sends nothing", async () => {
    const conn = await startListener({});
    await conn.finish();
    assertEquals(conn.errors, []);
    assertEquals(conn.pending(), 0);
  });
});
