/*
 * Calls between two protocols that are not the same, over a transport that
 * records the handshakes.
 *
 * The specification: "match=NONE if the server has not previously seen the
 * client's protocol. [...] In this case the client must then re-submit its
 * request with its protocol text".
 * https://avro.apache.org/docs/1.12.0/specification/#handshake
 */
import { assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../type/create_type.ts";
import { discoverProtocol } from "../discovery.ts";
import type {
  MessageTransportOptions,
  ProtocolDefinition,
} from "../definitions/protocol_definitions.ts";
import { readSingleMessage } from "../message_endpoint/helpers.ts";
import { RpcError } from "../definitions/rpc_error.ts";
import { Protocol } from "../protocol_core.ts";
import { toArrayBuffer } from "../protocol/protocol_helpers.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import {
  encodeHandshakeResponse,
  type HandshakeRequestMessage,
  type HandshakeResponseInit,
} from "../protocol/wire_format/handshake.ts";
import {
  decodeCallRequestEnvelope,
  decodeCallResponseEnvelope,
  encodeCallRequest,
  encodeCallResponse,
} from "../protocol/wire_format/messages.ts";

const BASE = {
  protocol: "Shop",
  types: [{
    name: "Item",
    type: "record",
    fields: [{ name: "id", type: "int" }],
  }],
  messages: {
    get: { request: [{ name: "id", type: "int" }], response: "Item" },
    log: {
      request: [{ name: "text", type: "string" }],
      response: "null",
      "one-way": true,
    },
  },
} satisfies ProtocolDefinition;

/** With a new field, a new parameter and a new message. */
const NEWER: ProtocolDefinition = {
  ...BASE,
  types: [{
    name: "Item",
    type: "record",
    fields: [
      { name: "name", type: "string", default: "?" },
      { name: "id", type: "int" },
    ],
  }],
  messages: {
    ...BASE.messages,
    get: {
      request: [
        { name: "verbose", type: "boolean", default: false },
        { name: "id", type: "int" },
      ],
      response: "Item",
    },
    count: { request: [], response: "int" },
  },
};

interface Exchange {
  match: string;
  sentProtocol: boolean;
  gotProtocol: boolean;
}

/** Connects a client to a server, and records what goes between them. */
function connect(
  client: Protocol,
  server: Protocol,
  options?: MessageTransportOptions,
) {
  const pair = createInMemoryTransportPair();
  const errors: unknown[] = [];
  const factory = async () => {
    const duplex = await pair.clientFactory();
    const listener = server.createListener(await pair.accept(), options);
    listener.addEventListener("error", (event) => errors.push(event));
    return duplex;
  };
  const emitter = client.createEmitter(factory);
  const exchanges: Exchange[] = [];
  emitter.addEventListener("handshake", (event) => {
    const { request, response } = (event as CustomEvent).detail;
    exchanges.push({
      match: response.match,
      sentProtocol: request.clientProtocol !== null,
      gotProtocol: response.serverProtocol !== null,
    });
  });
  const call = (name: string, request: unknown) =>
    client.emit(name, request, emitter);
  return { call, emitter, errors, exchanges, factory };
}

/** A server that keeps the requests that its handlers get. */
function createServer(definition: ProtocolDefinition, item: unknown) {
  const received: unknown[] = [];
  const server = Protocol.create(definition);
  server.on("get", (request) => {
    received.push(request);
    return item;
  });
  server.on("log", (request) => {
    received.push(request);
    return null;
  });
  return { received, server };
}

const FIRST = [
  { match: "NONE", sentProtocol: false, gotProtocol: true },
  { match: "BOTH", sentProtocol: true, gotProtocol: false },
];
const LATER = [{ match: "BOTH", sentProtocol: false, gotProtocol: false }];

describe("a call to a server with another protocol", () => {
  it("is sent again with the client's protocol, and handled once", async () => {
    const { server, received } = createServer(NEWER, { id: 7, name: "Cup" });
    const { call, errors, exchanges } = connect(Protocol.create(BASE), server);

    assertEquals(await call("get", { id: 7 }), { id: 7 });
    assertEquals(received, [{ verbose: false, id: 7 }]);
    assertEquals(exchanges, FIRST);
    assertEquals(errors, []);

    // Both know each other now.
    assertEquals(await call("get", { id: 8 }), { id: 7 });
    assertEquals(received.length, 2);
    assertEquals(exchanges, [...FIRST, ...LATER]);
  });

  it("also works when the client is the newer one", async () => {
    const { server, received } = createServer(BASE, { id: 7 });
    const { call } = connect(Protocol.create(NEWER), server);
    assertEquals(await call("get", { id: 7, verbose: true }), {
      id: 7,
      name: "?",
    });
    assertEquals(received, [{ id: 7 }]);
  });

  it("only fails for a message that one of them does not have", async () => {
    const { server } = createServer(BASE, { id: 7 });
    const { call } = connect(Protocol.create(NEWER), server);
    await assertRejects(
      () => call("count", {}),
      RpcError,
      "unsupported message: count",
    );
    assertEquals(await call("get", { id: 7, verbose: true }), {
      id: 7,
      name: "?",
    });
  });

  it("only fails for a message that is not compatible", async () => {
    const messages = {
      ...BASE.messages,
      count: { request: [], response: "string" },
    };
    const { server } = createServer({ ...BASE, messages }, { id: 7 });
    server.on("count", () => "many");
    const { call } = connect(Protocol.create(NEWER), server);
    await assertRejects(() => call("count", {}), Error, "string");
    assertEquals(await call("get", { id: 7, verbose: true }), {
      id: 7,
      name: "?",
    });
  });

  it("does not lose a one-way message", async () => {
    const { server, received } = createServer(NEWER, null);
    const { call, exchanges } = connect(Protocol.create(BASE), server);
    assertEquals(await call("log", { text: "hi" }), undefined);
    assertEquals(received, [{ text: "hi" }]);
    assertEquals(exchanges, FIRST);
  });

  it("works for calls that overlap, before and after the handshake", async () => {
    const { server } = createServer(NEWER, null);
    const received: number[] = [];
    server.on("get", (request) => {
      const { id } = request as { id: number };
      received.push(id);
      return { id: -id, name: "Cup" };
    });
    const { call } = connect(Protocol.create(BASE), server);
    const ids = Array.from({ length: 10 }, (_, i) => i + 1);
    for (let round = 0; round < 2; round++) {
      const calls = ids.map((id) => call("get", { id }));
      assertEquals(await Promise.all(calls), ids.map((id) => ({ id: -id })));
    }
    // Each was handled once per round.
    assertEquals(
      received.sort((a, b) => a - b),
      ids.flatMap((id) => [id, id]),
    );
  });

  it("needs no second request from a client that another one told about", async () => {
    const { server } = createServer(NEWER, { id: 7, name: "Cup" });
    await connect(Protocol.create(BASE), server).call("get", { id: 7 });
    const { call, exchanges } = connect(Protocol.create(BASE), server);
    assertEquals(await call("get", { id: 7 }), { id: 7 });
    assertEquals(exchanges, [
      { match: "CLIENT", sentProtocol: false, gotProtocol: true },
    ]);
  });

  it("works when the server hides its protocol until it gets the client's", async () => {
    const { server } = createServer(NEWER, { id: 7, name: "Cup" });
    const { call, exchanges } = connect(Protocol.create(BASE), server, {
      exposeProtocol: false,
    });
    assertEquals(await call("get", { id: 7 }), { id: 7 });
    assertEquals(exchanges, [
      { match: "NONE", sentProtocol: false, gotProtocol: false },
      { match: "CLIENT", sentProtocol: true, gotProtocol: true },
    ]);
  });

  it("works after many other protocols", async () => {
    const { server } = createServer(NEWER, { id: 7, name: "Cup" });
    const client = Protocol.create(BASE);
    const { call, exchanges } = connect(client, server);
    await call("get", { id: 7 });
    for (let i = 0; i < 100; i++) {
      const other = Protocol.create({ protocol: `Other${i}` });
      client.ensureEmitterResolvers(other.hashKey, other);
      server.ensureListenerResolvers(other.hashKey, other);
    }
    // The server has forgotten the client, which has to send its protocol again.
    assertEquals(server.hasListenerResolvers(client.hashKey), false);
    assertEquals(client.hasEmitterResolvers(server.hashKey), true);
    assertEquals(await call("get", { id: 7 }), { id: 7 });
    assertEquals(exchanges, [...FIRST, ...FIRST]);
  });

  it("works again after the server is replaced", async () => {
    const pair = createInMemoryTransportPair();
    let { server } = createServer(NEWER, { id: 7, name: "Cup" });
    const client = Protocol.create(BASE);
    const emitter = client.createEmitter(async () => {
      const duplex = await pair.clientFactory();
      server.createListener(await pair.accept());
      return duplex;
    });
    assertEquals(await client.emit("get", { id: 7 }, emitter), { id: 7 });
    server = createServer(
      { ...NEWER, protocol: "Shop2" },
      { id: 8, name: "Cup" },
    ).server;
    assertEquals(await client.emit("get", { id: 7 }, emitter), { id: 8 });
  });
});

describe("a listener", () => {
  it("only sends a handshake when it does not know the client", async () => {
    const { server, received } = createServer(BASE, { id: 7 });
    const { factory } = connect(server, server);
    const { requestType } = server.getMessage("get")!;
    const request = await encodeCallRequest({
      handshake: {
        clientHash: new Uint8Array(16),
        serverHash: server.getHashBytes(),
      },
      messageName: "get",
      request: { id: 7 },
      requestType,
    });
    const { readable, writable } = toBinaryDuplex(await factory());
    await writable.write(frameMessage(request));
    assertEquals(
      await readSingleMessage(readable),
      await encodeHandshakeResponse({
        match: "NONE",
        serverProtocol: server.toString(),
        serverHash: server.getHashBytes(),
        meta: {
          error: new TextEncoder().encode(
            "Error: unknown client protocol hash",
          ),
        },
      }),
    );
    assertEquals(received, []);
  });

  it("tells about the handshake", async () => {
    const { server } = createServer(BASE, { id: 7 });
    const pair = createInMemoryTransportPair();
    const emitter = server.createEmitter(pair.clientFactory);
    const result = server.emit("get", { id: 7 }, emitter);
    const listener = server.createListener(await pair.accept());
    let detail: { response: HandshakeResponseInit } | undefined;
    listener.addEventListener("handshake", (event) => {
      detail = (event as CustomEvent).detail;
    });
    await result;
    assertEquals(detail?.response, { match: "BOTH" });
  });

  it("gives an empty response to a message without a name", async () => {
    const { server } = createServer(BASE, { id: 7 });
    const { factory } = connect(server, server);
    const ping = await encodeCallRequest({
      handshake: {
        clientHash: server.getHashBytes(),
        serverHash: server.getHashBytes(),
      },
      messageName: "",
      request: "ignored",
      requestType: createType("string"),
    });
    const { readable, writable } = toBinaryDuplex(await factory());
    await writable.write(frameMessage(ping));
    const response = await readSingleMessage(readable);
    assertEquals(
      response,
      await encodeCallResponse({
        handshake: { match: "BOTH" },
        isError: false,
        payload: null,
        responseType: createType("null"),
        errorType: createType("null"),
      }),
    );
  });
});

describe("an emitter", () => {
  /** Answers each request with the next response. */
  function respond(...responses: HandshakeResponseInit[]) {
    const requests: HandshakeRequestMessage[] = [];
    const pair = createInMemoryTransportPair();
    const factory = async () => {
      const client = await pair.clientFactory();
      const { readable, writable } = toBinaryDuplex(await pair.accept());
      readSingleMessage(readable).then(async (request) => {
        const envelope = await decodeCallRequestEnvelope(
          toArrayBuffer(request),
          { expectHandshake: true },
        );
        requests.push(envelope.handshake!);
        const handshake = responses.shift()!;
        const response = handshake.match === "NONE"
          ? await encodeHandshakeResponse(handshake)
          : await encodeCallResponse({
            handshake,
            isError: false,
            payload: 7,
            responseType: createType("int"),
            errorType: createType("null"),
          });
        await writable.write(frameMessage(response));
      });
      return client;
    };
    const client = Protocol.create(NEWER);
    const emitter = client.createEmitter(factory);
    return {
      client,
      call: () => client.emit("count", {}, emitter),
      requests,
    };
  }
  const SERVER = Protocol.create({ ...NEWER, protocol: "Other" });
  const serverHash = SERVER.getHashBytes();
  const serverProtocol = SERVER.toString();

  it("sends its own hash first, and then that of the server", async () => {
    const { call, client, requests } = respond(
      { match: "NONE", serverHash, serverProtocol },
      { match: "BOTH" },
      { match: "BOTH" },
    );
    assertEquals(await call(), 7);
    assertEquals(await call(), 7);
    const clientHash = client.getHashBytes();
    const clientProtocol = client.toString();
    assertEquals(requests, [
      { clientHash, clientProtocol: null, serverHash: clientHash, meta: null },
      { clientHash, clientProtocol, serverHash, meta: null },
      { clientHash, clientProtocol: null, serverHash, meta: null },
    ]);
  });

  it("sends its protocol even if the first refusal has a reason", async () => {
    // As older versions of this library do.
    const meta = { error: new TextEncoder().encode("unknown") };
    const { call } = respond({ match: "NONE", meta }, { match: "BOTH" });
    assertEquals(await call(), 7);
  });

  it("does not send a request more than twice", async () => {
    const { call, requests } = respond({ match: "NONE" }, { match: "NONE" });
    await assertRejects(
      call,
      Error,
      "The server did not accept the client's protocol.",
    );
    assertEquals(requests.length, 2);
  });

  it("does not guess how to read a response", async () => {
    const { call } = respond({ match: "CLIENT", serverHash });
    await assertRejects(
      call,
      Error,
      "The server has another protocol, but did not send it.",
    );
  });

  it("refuses a protocol with the hash of another one", async () => {
    const { call, client } = respond({
      match: "CLIENT",
      serverHash,
      serverProtocol: Protocol.create(BASE).toString(),
    });
    await assertRejects(call, Error, "The protocol does not match its hash.");
    assertEquals(client.hasEmitterResolvers(SERVER.hashKey), false);
  });

  it("accepts the protocol of a server that is the same", async () => {
    const client = Protocol.create(NEWER);
    const { call } = respond({
      match: "CLIENT",
      serverHash: client.getHashBytes(),
      serverProtocol: client.toString(),
    });
    assertEquals(await call(), 7);
  });
});

describe("discoverProtocol", () => {
  it("gets the protocol of a server with the default options", async () => {
    const { server } = createServer(NEWER, null);
    const { factory } = connect(server, server);
    const found = await discoverProtocol(factory);
    assertEquals(found.toString(), server.toString());
  });
});

describe("decodeCallResponseEnvelope", () => {
  it("has nothing to read after a handshake that failed", async () => {
    const response = await encodeHandshakeResponse({ match: "NONE" });
    const envelope = await decodeCallResponseEnvelope(toArrayBuffer(response), {
      expectHandshake: true,
    });
    assertEquals(envelope.handshake?.match, "NONE");
    assertEquals(envelope.metadata, new Map());
    assertEquals(envelope.isError, false);
  });
});
