import { frameMessage } from "../../protocol/wire_format/framing.ts";
import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  MessageTransportOptions,
  ProtocolDefinition,
  ProtocolHandlerContext,
} from "../../definitions/protocol_definitions.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import { MessageReader } from "../../protocol/message_reader.ts";
import { MessageWriter } from "../../protocol/message_writer.ts";
import { toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import { createInMemoryTransportPair } from "../../protocol/transports/in_memory.ts";
import {
  type BinaryDuplexLike,
  toBinaryDuplex,
} from "../../protocol/transports/transport_helpers.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import {
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  type HandshakeRequestInit,
  readHandshakeResponseFromTap,
} from "../../protocol/wire_format/handshake.ts";
import {
  type CallRequestEnvelope,
  decodeCallRequestEnvelope,
  decodeCallResponse,
  decodeCallResponseEnvelope,
  encodeCallRequest,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { Protocol } from "../../protocol_core.ts";
import { createType } from "../../../type/create_type.ts";
import type { UnionType } from "../../../schemas/complex/union_type.ts";

const INT = createType("int");
const NULL = createType("null");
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
/** The same, but it is not one-way. */
const otherDefinition: ProtocolDefinition = {
  protocol: "Counter",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
    notify: { request: [{ name: "n", type: "int" }], response: "null" },
  },
};

type Handler = (n: number, context: ProtocolHandlerContext) => unknown;

function createServer(
  handlers: Record<string, Handler>,
  serverDefinition = definition,
) {
  const protocol = Protocol.create(serverDefinition);
  for (const [name, handler] of Object.entries(handlers)) {
    protocol.on(
      name,
      (request, _listener, context) =>
        handler((request as { n: number }).n, context!),
    );
  }
  return protocol;
}

async function connect() {
  const { clientFactory, accept } = createInMemoryTransportPair();
  return { client: await clientFactory(), server: await accept() };
}

/** Connects an emitter with a listener, and records what happens to them. */
async function start(
  server: Protocol,
  {
    client = Protocol.create(definition),
    emitterOptions = {},
    listenerOptions = {},
  }: {
    client?: Protocol;
    emitterOptions?: MessageTransportOptions;
    listenerOptions?: MessageTransportOptions;
  } = {},
) {
  const pair = await connect();
  const listener = server.createListener(pair.server, {
    mode: "stateful",
    ...listenerOptions,
  });
  const emitter = client.createEmitter(pair.client, emitterOptions);
  const handshakes: string[] = [];
  const errors: string[] = [];
  const eot: string[] = [];
  listener.addEventListener("handshake", (event) => {
    handshakes.push((event as CustomEvent).detail.response.match);
  });
  for (const [name, endpoint] of Object.entries({ emitter, listener })) {
    endpoint.addEventListener("error", (event) => {
      errors.push(`${name}: ${(event as ErrorEvent).error.message}`);
    });
    endpoint.addEventListener("eot", (event) => {
      eot.push(`${name}: ${(event as CustomEvent).detail.pending}`);
    });
  }
  const call = (name: string, n: number, options = {}) =>
    client.emit(name, { n }, emitter, options);
  return { call, client, emitter, eot, errors, handshakes, listener };
}

/** Speaks to one end of a connection without an emitter or a listener. */
function createPeer(transport: BinaryDuplexLike) {
  const duplex = toBinaryDuplex(transport);
  const reader = new MessageReader(duplex.readable);
  const writer = new MessageWriter(duplex.writable, 100);
  return {
    close: () => duplex.writable.close(),
    read: async () => {
      const message = await reader.next();
      return message && toArrayBuffer(message.payload);
    },
    write: (message: Uint8Array) => writer.write(message),
    writeRaw: (bytes: number[]) =>
      duplex.writable.write(Uint8Array.from(bytes)),
  };
}

/** A client without an emitter. */
function createRawClient(transport: BinaryDuplexLike, protocol: Protocol) {
  const peer = createPeer(transport);
  const handshake: HandshakeRequestInit = {
    clientHash: protocol.getHashBytes(),
    clientProtocol: null,
    serverHash: protocol.getHashBytes(),
  };
  return {
    ...peer,
    handshake,
    request: async (
      messageName: string,
      n: number,
      metadata = metadataWithId(n),
      withHandshake = false,
    ) =>
      await peer.write(
        await encodeCallRequest({
          handshake: withHandshake ? handshake : undefined,
          metadata,
          messageName,
          request: messageName === "" ? null : n,
          requestType: messageName === "" ? NULL : INT,
        }),
      ),
    response: async (expectHandshake = false) => {
      const { handshake, metadata, isError, payload } =
        await decodeCallResponse(
          (await peer.read())!,
          { responseType: INT, errorType: ERRORS, expectHandshake },
        );
      return { match: handshake?.match, metadata, isError, payload };
    },
  };
}

/** A server without a listener, which accepts the first handshake. */
async function startRawServer(emitterOptions?: MessageTransportOptions) {
  const protocol = Protocol.create(definition);
  const pair = await connect();
  const emitter = protocol.createEmitter(pair.client, emitterOptions);
  const peer = createPeer(pair.server);
  await peer.read();
  // Some servers send only the handshake, as there is no message.
  await peer.write(await encodeHandshakeResponse({ match: "BOTH" }));
  const request = async () =>
    await decodeCallRequestEnvelope((await peer.read())!, {
      expectHandshake: false,
    });
  const encode = (
    metadata: CallRequestEnvelope["metadata"],
    payload: number,
  ) =>
    encodeCallResponse({
      metadata,
      isError: false,
      payload,
      responseType: INT,
      errorType: ERRORS,
    });
  const respond = async (
    metadata: CallRequestEnvelope["metadata"],
    payload: number,
  ) => await peer.write(await encode(metadata, payload));
  const call = (n: number, options = {}) =>
    protocol.emit("twice", { n }, emitter, options);
  return { call, emitter, encode, peer, protocol, request, respond };
}

/** The metadata of a request or response with this id. */
function metadataWithId(id: number): CallRequestEnvelope["metadata"] {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, id);
  return new Map([["id", bytes]]);
}

const tick = () => new Promise((resolve) => setTimeout(resolve));

describe("Persistent connections", () => {
  it("use one handshake for all calls", async () => {
    const connection = await start(createServer({ twice: (n) => n * 2 }));
    const { call } = connection;
    assertEquals(await call("twice", 1), 2);
    assertEquals(await call("twice", 2), 4);
    assertEquals(connection.handshakes, ["BOTH"]);

    connection.emitter.destroy();
    await connection.listener.waitForClose();
    assertEquals(connection.errors, []);
    assertEquals(connection.eot, ["emitter: 0", "listener: 0"]);
  });

  it("exchange protocols that are not the same", async () => {
    const connection = await start(
      createServer({ twice: (n) => n * 2, notify: () => {} }, {
        ...definition,
        types: [{ name: "Unused", type: "fixed", size: 1 }],
      }),
    );
    assertEquals(await connection.call("twice", 4), 8);
    assertEquals(connection.handshakes, ["NONE", "BOTH"]);
    connection.emitter.destroy();
    await connection.listener.waitForClose();
  });

  it("give each call its own response when they overlap", async () => {
    const release = new Map<number, () => void>();
    const { call, emitter, listener } = await start(createServer({
      twice: (n) => new Promise((resolve) => release.set(n, () => resolve(-n))),
    }));
    const done: number[] = [];
    const calls = [1, 2, 3].map(async (n) => {
      assertEquals(await call("twice", n), -n);
      done.push(n);
    });
    while (release.size < 3) {
      await tick();
    }
    for (const n of [3, 1, 2]) {
      release.get(n)!();
      await tick();
    }
    await Promise.all(calls);
    assertEquals(done, [3, 1, 2]);
    emitter.destroy();
    await listener.waitForClose();
  });

  it("pass errors and metadata, and stay open after an error", async () => {
    const { call, emitter, errors, listener } = await start(createServer({
      twice: (n, { metadata, responseMetadata }) => {
        if (n < 0) {
          throw new RpcError("string", "negative");
        }
        responseMetadata.set("got", metadata.get("key")!);
        return n;
      },
    }));
    const error = await assertRejects(() => call("twice", -1), RpcError);
    assertEquals(error.data, "negative");
    let got: Uint8Array | undefined;
    const key = new Uint8Array([7]);
    await call("twice", 1, {
      metadata: { key },
      onMetadata: (metadata: Map<string, Uint8Array>) => {
        got = metadata.get("got");
      },
    });
    assertEquals(got, key);
    assertEquals(errors, []);
    emitter.destroy();
    await listener.waitForClose();
  });

  it("stay open when a handler sets metadata that is not valid", async () => {
    const { call, emitter, errors, listener } = await start(createServer({
      twice: (n, { responseMetadata }) => {
        if (n > 0) {
          return n;
        }
        responseMetadata.set("bad", 1 as unknown as Uint8Array);
        if (n < 0) {
          throw new RpcError("string", "negative");
        }
        return n;
      },
    }));
    for (const n of [0, -1]) {
      const error = await assertRejects(() => call("twice", n), RpcError);
      assertEquals(error.data, "invalid response for message: twice");
    }
    assertEquals(await call("twice", 1), 1);
    assertEquals(
      errors,
      Array(2).fill("listener: invalid response for message: twice"),
    );
    emitter.destroy();
    await listener.waitForClose();
  });

  it("send no response for a one-way message", async () => {
    const seen: number[] = [];
    const { call, emitter, errors, listener } = await start(createServer({
      twice: (n) => n * 2,
      notify: (n) => {
        seen.push(n);
        if (n === 2) {
          throw new Error("not today");
        }
      },
    }));
    assertEquals(await call("notify", 1), undefined);
    await call("notify", 2);
    assertEquals(await call("twice", 3), 6);
    assertEquals(seen, [1, 2]);
    // Nobody else would learn of it.
    assertEquals(errors, ["listener: not today"]);
    emitter.destroy();
    await listener.waitForClose();
  });

  it("let the client decide which messages are one-way", async () => {
    for (
      const [client, server] of [
        [definition, otherDefinition],
        [otherDefinition, definition],
      ]
    ) {
      const connection = await start(
        createServer({ twice: (n) => n, notify: () => {} }, server),
        {
          client: Protocol.create(client),
        },
      );
      const result = await connection.call("notify", 1);
      assertEquals(result, client === definition ? undefined : null);
      // A response too many or too few would make this one wrong.
      assertEquals(await connection.call("twice", 5), 5);
      connection.emitter.destroy();
      await connection.listener.waitForClose();
      assertEquals(connection.errors, []);
    }
  });
});

describe("StatefulEmitter", () => {
  it("fails all calls when the handshake is refused", async () => {
    const connection = await start(
      createServer({}, { protocol: "Counter" }),
      { listenerOptions: { exposeProtocol: false } },
    );
    // The client sent its protocol, so the server can read it. It only does not
    // have the message.
    await assertRejects(() => connection.call("twice", 1), Error);
    connection.emitter.destroy();
    await connection.listener.waitForClose();

    const protocol = Protocol.create(definition);
    const pair = await connect();
    const emitter = protocol.createEmitter(pair.client);
    const peer = createPeer(pair.server);
    const call = protocol.emit("twice", { n: 1 }, emitter);
    const failed = assertRejects(() => call, Error);
    for (let i = 0; i < 2; i++) {
      await peer.read();
      await peer.write(
        await encodeHandshakeResponse({
          match: "NONE",
          serverHash: protocol.getHashBytes(),
        }),
      );
    }
    await failed;
    assert(emitter.destroyed);
  });

  it("fails when the connection ends during the handshake", async () => {
    const protocol = Protocol.create(definition);
    const pair = await connect();
    const emitter = protocol.createEmitter(pair.client);
    await createPeer(pair.server).close();
    await assertRejects(
      () => protocol.emit("twice", { n: 1 }, emitter),
      Error,
      "closed during the handshake",
    );
  });

  it("fails calls when the server closes the connection", async () => {
    const { call, emitter, peer, request } = await startRawServer();
    let pending;
    emitter.addEventListener("eot", (event) => {
      pending = (event as CustomEvent).detail.pending;
    });
    emitter.addEventListener("error", () => assert(false));
    const calls = [call(1), call(2)];
    const failed = calls.map((c) =>
      assertRejects(() => c, Error, "The server closed the connection.")
    );
    await request();
    await peer.close();
    await Promise.all(failed);
    assertEquals(pending, 2);
    await assertRejects(() => call(3), Error, "closed the connection");
  });

  it("keeps a response that comes right before the end", async () => {
    for (const end of ["close", "broken"]) {
      const { call, emitter, encode, peer, request } = await startRawServer();
      let pending;
      emitter.addEventListener("eot", (event) => {
        pending = (event as CustomEvent).detail.pending;
      });
      const answered = call(1);
      const interrupted = assertRejects(() => call(2), Error);
      const { metadata } = await request();
      await request();
      // In one go, so that the end is there before the call reads its response.
      peer.writeRaw([...frameMessage(await encode(metadata, 10))]);
      if (end === "close") {
        peer.close();
      } else {
        peer.writeRaw([...frameMessage(new Uint8Array([2]))]);
      }
      assertEquals(await answered, 10);
      await interrupted;
      assertEquals(pending, 1);
    }
  });

  it("fails calls when a response cannot be read", async () => {
    const { call, emitter, peer, request } = await startRawServer();
    const errors: unknown[] = [];
    emitter.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error);
    });
    const result = call(1);
    const failed = assertRejects(() => result, Error);
    await request();
    await peer.write(new Uint8Array([2]));
    assertEquals(errors, [await failed]);
    assert(emitter.destroyed);
  });

  it("fails calls when a request cannot be written", async () => {
    const protocol = Protocol.create(definition);
    const pair = await connect();
    const duplex = toBinaryDuplex(pair.client);
    let broken = false;
    const emitter = protocol.createEmitter({
      readable: duplex.readable,
      writable: {
        write: async (chunk) => {
          if (broken) {
            throw new Error("broken pipe");
          }
          await duplex.writable.write(chunk);
        },
        close: () => duplex.writable.close(),
      },
    });
    const peer = createPeer(pair.server);
    await peer.read();
    await peer.write(await encodeHandshakeResponse({ match: "BOTH" }));
    await tick();
    broken = true;
    for (const name of ["notify", "twice"]) {
      await assertRejects(
        () => protocol.emit(name, { n: 1 }, emitter),
        Error,
        "broken pipe",
      );
    }
    assert(emitter.destroyed);
  });

  it("fails calls when it is destroyed, and closes the connection", async () => {
    const { call, emitter, peer, request } = await startRawServer();
    const result = call(1);
    const failed = assertRejects(() => result, Error, "emitter destroyed");
    await request();
    emitter.destroy();
    emitter.destroy();
    await failed;
    assertEquals(await peer.read(), null);
  });

  it("keeps the other calls when one is stopped", async () => {
    const { call, emitter, request, respond } = await startRawServer({
      requestTimeout: 50,
    });
    const slow = assertRejects(() => call(1), DOMException, "50 ms");
    const first = await request();
    await slow;
    const controller = new AbortController();
    const reason = new Error("not needed");
    const aborted = call(2, { signal: controller.signal });
    const second = await request();
    controller.abort(reason);
    assertStrictEquals(await assertRejects(() => aborted), reason);

    const result = call(3);
    const third = await request();
    // The late responses are for nobody.
    await respond(first.metadata, 10);
    await respond(second.metadata, 20);
    await respond(third.metadata, 30);
    assertEquals(await result, 30);
    emitter.destroy();
  });

  it("does not send a request that is stopped while it is encoded", async () => {
    const { call, emitter, protocol, request, respond } =
      await startRawServer();
    const controller = new AbortController();
    const reason = new Error("stop");
    const stopsItself = {
      get n() {
        controller.abort(reason);
        return 1;
      },
    };
    const { signal } = controller;
    const error = await assertRejects(() =>
      protocol.emit("twice", stopsItself, emitter, { signal })
    );
    assertStrictEquals(error, reason);
    const result = call(2);
    const { bodyTap } = await request();
    assertEquals(await INT.read(bodyTap), 2);
    await respond(new Map(), 4);
    assertEquals(await result, 4);
    emitter.destroy();
  });

  it("reads responses without an id in order, also after a stopped call", async () => {
    const { call, emitter, request, respond } = await startRawServer();
    const controller = new AbortController();
    const aborted = call(1, { signal: controller.signal });
    await request();
    controller.abort(new Error("stop"));
    await assertRejects(() => aborted, Error, "stop");
    const calls = [call(2), call(3)];
    await request();
    await request();
    for (const n of [10, 20, 30, 40]) {
      await respond(new Map(), n);
    }
    assertEquals(await Promise.all(calls), [20, 30]);
    await tick();
    assert(!emitter.destroyed);
    emitter.destroy();
  });

  it("ignores a response with an unknown id", async () => {
    const { call, emitter, request, respond } = await startRawServer();
    const result = call(1);
    const { metadata } = await request();
    await respond(metadataWithId(12345), 10);
    await respond(metadata, 20);
    assertEquals(await result, 20);
    emitter.destroy();
  });

  it("finds the call when the server sends the negative of the id", async () => {
    const { call, emitter, request, respond } = await startRawServer();
    const calls = [call(1), call(2)];
    const ids: number[] = [];
    for (let i = 0; i < 2; i++) {
      const id = (await request()).metadata.get("id")!;
      ids.push(new DataView(id.buffer, id.byteOffset).getInt32(0));
    }
    await respond(metadataWithId(-ids[1]), 20);
    await respond(metadataWithId(-ids[0]), 10);
    assertEquals(await Promise.all(calls), [10, 20]);
    emitter.destroy();
  });

  it("stays usable after a request that is not valid", async () => {
    const { call, emitter, request, respond } = await startRawServer();
    await assertRejects(() => call("no number" as unknown as number), Error);
    const result = call(1);
    await request();
    await respond(new Map(), 20);
    assertEquals(await result, 20);
    emitter.destroy();
  });
});

describe("StatefulListener", () => {
  async function startListener(
    handlers: Record<string, Handler>,
    options: MessageTransportOptions = {},
  ) {
    const protocol = createServer(handlers);
    const pair = await connect();
    const listener = protocol.createListener(pair.server, {
      mode: "stateful",
      ...options,
    });
    const errors: string[] = [];
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    let pending: number | undefined;
    listener.addEventListener("eot", (event) => {
      pending = (event as CustomEvent).detail.pending;
    });
    const client = createRawClient(pair.client, protocol);
    return { client, errors, listener, pending: () => pending, protocol };
  }

  it("answers the first request together with the handshake", async () => {
    const { client, listener } = await startListener({
      twice: (n) => n * 2,
      notify: () => {},
    });
    await client.request("twice", 1, new Map(), true);
    assertEquals(await client.response(true), {
      match: "BOTH",
      metadata: new Map(),
      isError: false,
      payload: 2,
    });
    await client.request("twice", 2);
    assertEquals(await client.response(), {
      match: undefined,
      metadata: metadataWithId(2),
      isError: false,
      payload: 4,
    });
    await client.close();
    await listener.waitForClose();
    assertEquals(await client.read(), null);
  });

  it("answers a handshake without a request, and then makes ids positive", async () => {
    const { client, errors, listener } = await startListener({
      twice: (n) => n * 2,
    });
    const handshakes: string[] = [];
    listener.addEventListener("handshake", (event) => {
      handshakes.push((event as CustomEvent).detail.response.match);
    });
    const shake = async (init: HandshakeRequestInit) => {
      await client.write(await encodeHandshakeRequest(init));
      // Only a handshake too, as there is no request to answer.
      const response = (await client.read())!;
      const tap = new ReadableTap(response);
      const { match } = await readHandshakeResponseFromTap(tap);
      assertEquals(tap.getPos(), response.byteLength);
      return match;
    };
    const unknown = { ...client.handshake, clientHash: new Uint8Array(16) };
    assertEquals(await shake(unknown), "NONE");
    assertEquals(await shake(client.handshake), "BOTH");
    assertEquals(handshakes, ["NONE", "BOTH"]);
    for (
      const [sent, received] of [
        [metadataWithId(-7), metadataWithId(7)],
        // avro-js only sends negative ones, so another client has sent this.
        [metadataWithId(7), metadataWithId(7)],
        // Not an id, so it comes back as it is.
        [
          new Map([["id", new Uint8Array(3)]]),
          new Map([["id", new Uint8Array(3)]]),
        ],
        [new Map(), new Map()],
      ] as [Map<string, Uint8Array>, Map<string, Uint8Array>][]
    ) {
      await client.request("twice", 3, sent);
      const { metadata, payload } = await client.response();
      assertEquals([metadata, payload], [received, 6]);
    }
    assertEquals(errors, []);
    await client.close();
    await listener.waitForClose();
  });

  it("keeps the id of a client that starts with a request", async () => {
    const { client } = await startListener({ twice: (n) => n * 2 });
    for (const isFirst of [true, false]) {
      await client.request("twice", 3, metadataWithId(-7), isFirst);
      const { metadata } = await client.response(isFirst);
      assertEquals(metadata, metadataWithId(-7));
    }
  });

  it("leaves the first message to a decoder that the caller has", async () => {
    const decoded: number[] = [];
    const { client, errors, listener } = await startListener({}, {
      requestDecoder: (buffer) => {
        decoded.push(buffer.byteLength);
        return Promise.reject(new Error("refused"));
      },
    });
    const handshake = await encodeHandshakeRequest(client.handshake);
    await client.write(handshake);
    await listener.waitForClose();
    assertEquals([decoded, errors], [[handshake.length], ["refused"]]);
  });

  it("copies an id that is part of a larger buffer", async () => {
    // As a Buffer in Node.
    class View extends Uint8Array {
      override slice(start?: number, end?: number) {
        return this.subarray(start, end);
      }
    }
    const memory = new View(12).fill(1);
    const { client } = await startListener({
      twice: (n, { metadata }) => {
        metadata.get("id")!.fill(9);
        return n * 2;
      },
    }, {
      requestDecoder: async (buffer, options) => {
        const envelope = await decodeCallRequestEnvelope(buffer, options);
        memory.set(envelope.metadata.get("id")!, 4);
        const metadata = new Map([["id", memory.subarray(4, 8)]]);
        return { ...envelope, metadata };
      },
    });
    await client.request("twice", 3, metadataWithId(-7), true);
    const { metadata } = await client.response(true);
    assertEquals(metadata, metadataWithId(-7));
  });

  it("closes the connection when it refuses a protocol twice", async () => {
    const { client, errors, listener } = await startListener({});
    const clientHash = new Uint8Array(16);
    const unknown = { ...client.handshake, clientHash };
    const refused = { ...unknown, clientProtocol: "no protocol" };
    // Without a protocol it is a question, which a client can ask again.
    for (const handshake of [unknown, unknown, refused, refused]) {
      await client.write(await encodeHandshakeRequest(handshake));
      const tap = new ReadableTap((await client.read())!);
      assertEquals((await readHandshakeResponseFromTap(tap)).match, "NONE");
    }
    await listener.waitForClose();
    assertEquals(errors, ["The protocol of the client was refused again."]);
    assertEquals(await client.read(), null);
  });

  it("closes the connection when a handshake or its request is cut off", async () => {
    for (const change of [-1, 1]) {
      const { client, errors, listener } = await startListener({});
      const handshake = await encodeHandshakeRequest(client.handshake);
      const message = new Uint8Array(handshake.length + change);
      message.set(handshake.subarray(0, message.length));
      await client.write(message);
      await listener.waitForClose();
      assertEquals(errors.length, 1);
      assertEquals(await client.read(), null);
    }
  });

  it("answers a one-way message if it has the handshake", async () => {
    const { client } = await startListener({ notify: () => {} });
    await client.request("notify", 1, new Map(), true);
    const response = await client.read();
    assert(response);
    assertEquals(
      (await decodeCallResponseEnvelope(response)).handshake?.match,
      "BOTH",
    );
    await client.close();
  });

  it("sends nothing for a one-way message after the handshake", async () => {
    const { client, listener } = await startListener({
      notify: (n) => {
        if (n === 2) {
          throw new Error("not today");
        }
      },
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.request("notify", 1);
    await client.request("notify", 2, new Map());
    await client.close();
    await listener.waitForClose();
    assertEquals(await client.read(), null);
  });

  it("answers requests without an id in order", async () => {
    const release: (() => void)[] = [];
    const { client, listener } = await startListener({
      twice: (n) => new Promise((resolve) => release[n] = () => resolve(n)),
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.request("twice", 1, new Map());
    await client.request("twice", 2, new Map([["id", new Uint8Array(3)]]));
    await client.request("twice", 3);
    await tick();
    release[2]();
    release[3]();
    assertEquals((await client.response()).payload, 3);
    release[1]();
    assertEquals((await client.response()).payload, 1);
    assertEquals((await client.response()).payload, 2);
    await client.close();
    await listener.waitForClose();
  });

  it("answers what it has before it closes the connection", async () => {
    let release = () => {};
    const { client, errors, listener, pending } = await startListener({
      twice: (n) => new Promise((resolve) => release = () => resolve(n)),
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.request("twice", 1);
    await tick();
    listener.destroy();
    await client.request("twice", 2);
    await tick();
    assertEquals(pending(), undefined);
    release();
    assertEquals((await client.response()).payload, 1);
    assertEquals(await client.read(), null);
    await listener.waitForClose();
    assertEquals(pending(), 1);
    assertEquals(errors, []);
  });

  it("answers with an error when it is destroyed without waiting", async () => {
    let signal: AbortSignal | undefined;
    const { client, listener } = await startListener({
      twice: (_n, context) => {
        signal = context.signal;
        return new Promise(() => {});
      },
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.request("twice", 1);
    await tick();
    listener.destroy(true);
    assertEquals((await client.response()).payload, {
      string: "listener destroyed",
    });
    assert(signal!.aborted);
    await listener.waitForClose();
    assertEquals(await client.read(), null);
  });

  it("limits the time of each request, not of the connection", async () => {
    const { client, errors, listener } = await startListener({
      twice: (n) => n < 0 ? new Promise(() => {}) : n,
    }, { requestTimeout: 30 });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.request("twice", -1);
    assertEquals((await client.response()).payload, {
      string: "request timeout",
    });
    await new Promise((resolve) => setTimeout(resolve, 40));
    await client.request("twice", 1);
    assertEquals((await client.response()).payload, 1);
    assertEquals(errors, ["request timeout"]);
    await client.close();
    await listener.waitForClose();
  });

  it("leaves no timer behind", async () => {
    const { setTimeout, clearTimeout } = globalThis;
    const timers = new Set<unknown>();
    // Only those of the requests have this delay.
    const requestTimeout = 12_345;
    globalThis.setTimeout = ((callback: () => void, delay?: number) => {
      const id = setTimeout(callback, delay);
      if (delay === requestTimeout) {
        timers.add(id);
      }
      return id;
    }) as typeof setTimeout;
    globalThis.clearTimeout = (id) => {
      timers.delete(id);
      clearTimeout(id);
    };
    try {
      let count = 0;
      const { client, listener } = await startListener({
        twice: (n) => {
          count = timers.size;
          return n;
        },
      }, { requestTimeout });
      await client.request("twice", 1, undefined, true);
      await client.response(true);
      await client.request("twice", 2);
      await client.response();
      assertEquals(count, 1);
      await client.close();
      await listener.waitForClose();
      assertEquals(timers.size, 0);
    } finally {
      Object.assign(globalThis, { setTimeout, clearTimeout });
    }
  });

  it("reads no more than 100 requests before it answers one", async () => {
    const release: (() => void)[] = [];
    const { client, listener } = await startListener({
      twice: (n) => new Promise((resolve) => release.push(() => resolve(n))),
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    for (let n = 1; n <= 102; n++) {
      await client.request("twice", n);
    }
    await new Promise((resolve) => setTimeout(resolve, 30));
    assertEquals(release.length, 100);
    release[50]();
    assertEquals((await client.response()).payload, 51);
    await new Promise((resolve) => setTimeout(resolve, 10));
    assertEquals(release.length, 101);
    // The last request is not read any more.
    listener.destroy(true);
    for (let i = 0; i < 100; i++) {
      assert((await client.response()).isError);
    }
    assertEquals(await client.read(), null);
    assertEquals(release.length, 101);
  });

  it("closes the connection when a request is too large", async () => {
    const { client, errors, listener } = await startListener({}, {
      maxRequestSize: 200,
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.write(new Uint8Array(201));
    await listener.waitForClose();
    assertEquals(errors, ["message too large: 201 bytes (max: 200)"]);
    assertEquals(await client.read(), null);
  });

  it("closes the connection when a request does not end", async () => {
    const { client, errors, listener } = await startListener({}, {
      requestTimeout: 20,
    });
    await client.request("", 0, new Map(), true);
    await client.read();
    await client.writeRaw([0, 0, 0, 5, 1]);
    await listener.waitForClose();
    assertEquals(errors, ["The rest of a message did not arrive in time."]);
  });

  it("closes the connection when there is no handshake", async () => {
    const { client, errors, listener } = await startListener({}, {
      requestDecoder: async (buffer) =>
        await decodeCallRequestEnvelope(buffer, { expectHandshake: false }),
    });
    await client.request("twice", 1);
    await listener.waitForClose();
    assertEquals(errors, ["missing handshake request"]);
  });

  it("closes the connection when the client takes no responses", async () => {
    const protocol = createServer({ twice: (n) => n });
    const pair = await connect();
    const listener = protocol.createListener({
      readable: pair.server.readable,
      writable: {
        write: () => new Promise(() => {}),
        close: () => new Promise(() => {}),
      },
    }, { mode: "stateful", requestTimeout: 20 });
    const errors: string[] = [];
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    await createRawClient(pair.client, protocol).request(
      "twice",
      1,
      undefined,
      true,
    );
    await listener.waitForClose();
    assertEquals(errors, ["The other end did not take a message in time."]);
  });

  it("closes the connection when a response cannot be written", async () => {
    const protocol = createServer({ twice: (n) => n });
    const pair = await connect();
    const listener = protocol.createListener({
      readable: pair.server.readable,
      writable: {
        write: () => Promise.reject(new Error("broken pipe")),
        close: () => Promise.reject(new Error("broken pipe")),
      },
    }, { mode: "stateful" });
    const errors: string[] = [];
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    await createRawClient(pair.client, protocol).request(
      "twice",
      1,
      undefined,
      true,
    );
    await listener.waitForClose();
    assertEquals(errors, ["broken pipe"]);
  });
});
