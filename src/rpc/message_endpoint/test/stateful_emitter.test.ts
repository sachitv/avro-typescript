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
} from "../../definitions/protocol_definitions.ts";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { createType } from "../../../type/create_type.ts";
import { MessageReader } from "../../protocol/message_reader.ts";
import { MessageWriter } from "../../protocol/message_writer.ts";
import { toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import { createInMemoryTransportPair } from "../../protocol/transports/in_memory.ts";
import {
  type BinaryDuplexLike,
  toBinaryDuplex,
} from "../../protocol/transports/transport_helpers.ts";
import {
  encodeHandshakeResponse,
  type HandshakeResponseInit,
} from "../../protocol/wire_format/handshake.ts";
import {
  type CallRequestEnvelope,
  decodeCallRequestEnvelope,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { frameMessage } from "../../protocol/wire_format/framing.ts";
import { Protocol } from "../../protocol_core.ts";
import { StatefulEmitter } from "../stateful_emitter.ts";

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

function metadataWithId(id: number): CallRequestEnvelope["metadata"] {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, id);
  return new Map([["id", bytes]]);
}

function idOf(metadata: CallRequestEnvelope["metadata"]): number {
  const bytes = metadata.get("id")!;
  return new DataView(bytes.buffer, bytes.byteOffset, 4).getInt32(0);
}

async function startEmitter(options: MessageTransportOptions = {}) {
  const protocol = Protocol.create(definition);
  const { clientFactory, accept } = createInMemoryTransportPair();
  const client = await clientFactory();
  const server = await accept();
  const emitter = new StatefulEmitter(
    protocol,
    client,
    options,
    Protocol.create,
  );
  const duplex = toBinaryDuplex(server);
  const reader = new MessageReader(duplex.readable);
  const writer = new MessageWriter(duplex.writable, 2048);
  const peer = {
    read: async () => {
      const message = await reader.next();
      return message ? toArrayBuffer(message.payload) : null;
    },
    write: (message: Uint8Array) => writer.write(message),
    writeRaw: (bytes: Uint8Array) => duplex.writable.write(bytes),
    close: () => duplex.writable.close(),
  };
  const readHandshake = async () =>
    await decodeCallRequestEnvelope((await peer.read())!, {
      expectHandshake: true,
    });
  const readRequest = async () =>
    await decodeCallRequestEnvelope((await peer.read())!, {
      expectHandshake: false,
    });
  const sendHandshake = async (
    match: HandshakeResponseInit["match"],
    extra: Omit<HandshakeResponseInit, "match"> = {},
  ) => await peer.write(await encodeHandshakeResponse({ match, ...extra }));
  const connect = async () => {
    await readHandshake();
    await sendHandshake("BOTH");
  };
  const respond = async (
    metadata: CallRequestEnvelope["metadata"],
    payload: number,
  ) =>
    await peer.write(
      await encodeCallResponse({
        metadata,
        isError: false,
        payload,
        responseType: INT,
        errorType: ERRORS,
      }),
    );
  return {
    connect,
    emitter,
    peer,
    protocol,
    readHandshake,
    readRequest,
    respond,
    sendHandshake,
    twice: protocol.getMessage("twice")!,
    notify: protocol.getMessage("notify")!,
  };
}

function errorLog(emitter: StatefulEmitter) {
  const errors: Error[] = [];
  emitter.addEventListener("error", (event) => {
    errors.push((event as ErrorEvent).error);
  });
  return errors;
}

describe("StatefulEmitter", () => {
  it("sends a handshake and a call, and returns the response", async () => {
    const conn = await startEmitter();
    const handshake = await conn.readHandshake();
    assertEquals(handshake.handshake, {
      clientHash: conn.protocol.getHashBytes(),
      clientProtocol: null,
      serverHash: conn.protocol.getHashBytes(),
      meta: null,
    });
    assertEquals(handshake.messageName, "");
    await conn.sendHandshake("BOTH");
    let got: CallRequestEnvelope["metadata"] | undefined;
    const call = conn.emitter.send(conn.twice, { n: 3 }, {
      onMetadata: (metadata) => got = metadata,
    });
    const request = await conn.readRequest();
    assertEquals(request.messageName, "twice");
    assertEquals(idOf(request.metadata), 2);
    assertEquals(await INT.read(request.bodyTap), 3);
    await conn.respond(request.metadata, 6);
    assertEquals(await call, 6);
    assertEquals(got, metadataWithId(2));
    conn.emitter.destroy();
  });

  it("sends the client protocol again after a NONE handshake", async () => {
    const conn = await startEmitter();
    const first = await conn.readHandshake();
    assertEquals(first.handshake?.clientProtocol, null);
    await conn.sendHandshake("NONE", {
      serverProtocol: conn.protocol.toString(),
      serverHash: conn.protocol.getHashBytes(),
    });
    const second = await conn.readHandshake();
    assertEquals(second.handshake?.clientProtocol, conn.protocol.toString());
    await conn.sendHandshake("BOTH");
    const call = conn.emitter.send(conn.twice, { n: 1 });
    const request = await conn.readRequest();
    assertEquals(idOf(request.metadata), 3);
    await conn.respond(request.metadata, 2);
    assertEquals(await call, 2);
    conn.emitter.destroy();
  });

  it("fails calls when the connection closes during the handshake", async () => {
    const conn = await startEmitter();
    const reported = new Promise<Error>((resolve) =>
      conn.emitter.addEventListener(
        "error",
        (event) => resolve((event as ErrorEvent).error),
      )
    );
    await conn.readHandshake();
    await conn.peer.close();
    const error = await assertRejects(
      () => conn.emitter.send(conn.twice, { n: 1 }),
      Error,
      "The connection was closed during the handshake.",
    );
    assertStrictEquals(await reported, error);
    assert(conn.emitter.destroyed);
    const later = await assertRejects(
      () => conn.emitter.send(conn.twice, { n: 1 }),
      Error,
      "The connection was closed during the handshake.",
    );
    assertStrictEquals(later, error);
  });

  it("fails calls when the server closes the connection", async () => {
    const conn = await startEmitter();
    await conn.connect();
    let pending: number | undefined;
    conn.emitter.addEventListener("eot", (event) => {
      pending = (event as CustomEvent).detail.pending;
    });
    const errors = errorLog(conn.emitter);
    const call = conn.emitter.send(conn.twice, { n: 1 });
    await conn.readRequest();
    await conn.peer.close();
    await assertRejects(
      () => call,
      Error,
      "The server closed the connection.",
    );
    assertEquals(pending, 1);
    assertEquals(errors, []);
    assert(conn.emitter.destroyed);
  });

  it("finds overlapping calls by their negative ids and ignores unknown ids", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const first = conn.emitter.send(conn.twice, { n: 1 });
    const second = conn.emitter.send(conn.twice, { n: 2 });
    const firstRequest = await conn.readRequest();
    const secondRequest = await conn.readRequest();
    const [firstId, secondId] = [
      idOf(firstRequest.metadata),
      idOf(secondRequest.metadata),
    ];
    assertEquals([firstId, secondId], [2, 3]);
    await conn.respond(metadataWithId(12345), 99);
    await conn.respond(metadataWithId(-secondId), 20);
    await conn.respond(metadataWithId(-firstId), 10);
    assertEquals(await Promise.all([first, second]), [10, 20]);
    conn.emitter.destroy();
  });

  it("reads responses without an id in order", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const calls = [
      conn.emitter.send(conn.twice, { n: 1 }),
      conn.emitter.send(conn.twice, { n: 2 }),
      conn.emitter.send(conn.twice, { n: 3 }),
    ];
    await conn.readRequest();
    await conn.readRequest();
    await conn.readRequest();
    await conn.respond(new Map(), 10);
    await conn.respond(new Map([["id", new Uint8Array(3)]]), 20);
    await conn.respond(new Map(), 30);
    assertEquals(await Promise.all(calls), [10, 20, 30]);
    conn.emitter.destroy();
  });

  it("does not send a request that is stopped while it is encoded", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const controller = new AbortController();
    const reason = new Error("stop");
    const stopsItself = {
      get n() {
        controller.abort(reason);
        return 1;
      },
    };
    const error = await assertRejects(() =>
      conn.emitter.send(conn.twice, stopsItself, { signal: controller.signal })
    );
    assertStrictEquals(error, reason);
    const call = conn.emitter.send(conn.twice, { n: 2 });
    const request = await conn.readRequest();
    assertEquals(await INT.read(request.bodyTap), 2);
    await conn.respond(request.metadata, 4);
    assertEquals(await call, 4);
    conn.emitter.destroy();
  });

  it("gives a response that comes right before the end to its call", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const call = conn.emitter.send(conn.twice, { n: 1 });
    const request = await conn.readRequest();
    const response = await encodeCallResponse({
      metadata: request.metadata,
      isError: false,
      payload: 2,
      responseType: INT,
      errorType: ERRORS,
    });
    // In one go, so that the end is there before the call reads its response.
    conn.peer.writeRaw(frameMessage(response));
    conn.peer.close();
    assertEquals(await call, 2);
  });

  it("fails a call that has its response when it is destroyed", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const call = conn.emitter.send(conn.twice, { n: 1 }, {
      onMetadata: () => conn.emitter.destroy(),
    });
    const request = await conn.readRequest();
    await conn.respond(request.metadata, 2);
    await assertRejects(() => call, Error, "emitter destroyed");
  });

  it("sends a one-way message without waiting for a response", async () => {
    const conn = await startEmitter();
    await conn.connect();
    assertEquals(await conn.emitter.send(conn.notify, { n: 1 }), undefined);
    const notifyRequest = await conn.readRequest();
    assertEquals(notifyRequest.messageName, "notify");
    assertEquals(await INT.read(notifyRequest.bodyTap), 1);
    const call = conn.emitter.send(conn.twice, { n: 2 });
    const request = await conn.readRequest();
    await conn.respond(request.metadata, 4);
    assertEquals(await call, 4);
    conn.emitter.destroy();
  });

  it("fails calls when a request cannot be written", async () => {
    const protocol = Protocol.create(definition);
    const { clientFactory, accept } = createInMemoryTransportPair();
    const rawClient = await clientFactory();
    const server = await accept();
    const client = toBinaryDuplex(rawClient);
    let broken = false;
    const emitter = new StatefulEmitter(
      protocol,
      {
        readable: client.readable,
        writable: {
          write: async (chunk: Uint8Array) => {
            if (broken) {
              throw new Error("broken pipe");
            }
            await client.writable.write(chunk);
          },
          close: () => client.writable.close(),
        } satisfies BinaryDuplexLike["writable"],
      },
      {},
      Protocol.create,
    );
    const serverDuplex = toBinaryDuplex(server);
    const reader = new MessageReader(serverDuplex.readable);
    const writer = new MessageWriter(serverDuplex.writable, 2048);
    await reader.next();
    await writer.write(await encodeHandshakeResponse({ match: "BOTH" }));
    broken = true;
    const errors = errorLog(emitter);
    const error = await assertRejects(
      () => emitter.send(protocol.getMessage("twice")!, { n: 1 }),
      Error,
      "broken pipe",
    );
    assertEquals(errors, [error]);
    assert(emitter.destroyed);
    const later = await assertRejects(
      () => emitter.send(protocol.getMessage("twice")!, { n: 1 }),
      Error,
      "broken pipe",
    );
    assertStrictEquals(later, error);
  });

  it("fails calls and reports an error when a response cannot be decoded", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const errors = errorLog(conn.emitter);
    const call = conn.emitter.send(conn.twice, { n: 1 });
    await conn.readRequest();
    await conn.peer.write(new Uint8Array([2]));
    const error = await assertRejects(() => call, Error);
    assertEquals(errors.length, 1);
    assertStrictEquals(errors[0], error);
    assert(conn.emitter.destroyed);
  });

  it("destroy fails pending calls and emits eot", async () => {
    const conn = await startEmitter();
    await conn.connect();
    const errors = errorLog(conn.emitter);
    let pending: number | undefined;
    conn.emitter.addEventListener("eot", (event) => {
      pending = (event as CustomEvent).detail.pending;
    });
    const call = conn.emitter.send(conn.twice, { n: 1 });
    await conn.readRequest();
    conn.emitter.destroy();
    conn.emitter.destroy();
    const error = await assertRejects(
      () => call,
      Error,
      "emitter destroyed",
    );
    assertEquals(error.name, "Error");
    assertEquals(pending, 1);
    assertEquals(errors, []);
    assertEquals(await conn.peer.read(), null);
    assert(conn.emitter.destroyed);
  });

  it("does not report an error when the read is stopped by destroy", async () => {
    const conn = await startEmitter();
    const errors = errorLog(conn.emitter);
    await conn.readHandshake();
    conn.emitter.destroy();
    await assertRejects(
      () => conn.emitter.send(conn.twice, { n: 1 }),
      Error,
      "emitter destroyed",
    );
    assertEquals(await conn.peer.read(), null);
    // Let the pending read's rejection reach the run loop.
    await Promise.resolve();
    await Promise.resolve();
    assertEquals(errors, []);
  });
});
