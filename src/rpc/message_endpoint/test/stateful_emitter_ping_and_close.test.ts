import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { MessageTransportOptions } from "../../definitions/protocol_definitions.ts";
import { Protocol } from "../../protocol_core.ts";
import { StatefulEmitter } from "../stateful_emitter.ts";
import { createInMemoryTransportPair } from "../../protocol/transports/in_memory.ts";
import { toBinaryDuplex } from "../../protocol/transports/transport_helpers.ts";
import { getConnectionFraming } from "../../protocol/connection_framing.ts";
import { MessageReader } from "../../protocol/message_reader.ts";
import { MessageWriter } from "../../protocol/message_writer.ts";
import {
  decodeCallRequestEnvelope,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { encodeHandshakeResponse } from "../../protocol/wire_format/handshake.ts";
import { createType } from "../../../type/create_type.ts";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";

const DEFINITION = {
  protocol: "P",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
    notify: {
      request: [{ name: "n", type: "int" }],
      response: "null",
      "one-way": true,
    },
  },
};
const INT = createType("int");

async function start(options: MessageTransportOptions = {}) {
  const protocol = Protocol.create(DEFINITION);
  const pair = createInMemoryTransportPair();
  const client = await pair.clientFactory();
  const server = await pair.accept();
  const emitter = new StatefulEmitter(
    protocol,
    client,
    options,
    Protocol.create,
  );
  const duplex = toBinaryDuplex(server);
  const framing = getConnectionFraming(options);
  const reader = new MessageReader(duplex.readable, { framing });
  const writer = new MessageWriter(duplex.writable, 100, undefined, framing);
  const next = async () => {
    const message = await reader.next();
    if (!message) {
      throw new Error("connection closed");
    }
    return message;
  };
  const handshake = async () => {
    const message = await next();
    const envelope = await decodeCallRequestEnvelope(message.payload, {
      expectHandshake: true,
    });
    await writer.write(
      await encodeHandshakeResponse({ match: "BOTH" }),
      message.serial ?? 0,
    );
    return envelope;
  };
  const readRequest = async () => {
    const message = await next();
    const envelope = await decodeCallRequestEnvelope(message.payload, {
      expectHandshake: false,
    });
    return { ...message, envelope };
  };
  return {
    emitter,
    handshake,
    protocol,
    readRequest,
    writeResponse: (payload: Uint8Array, serial?: number) =>
      writer.write(payload, serial),
  };
}

describe("StatefulEmitter", () => {
  it("sends a call and passes response metadata only to a callback that is given", async () => {
    const { emitter, handshake, protocol, readRequest, writeResponse } =
      await start();
    await handshake();
    const twice = protocol.getMessages().get("twice")!;
    const response = (metadata: Map<string, Uint8Array>, value: number) =>
      encodeCallResponse({
        metadata,
        isError: false,
        payload: value,
        responseType: twice.responseType,
        errorType: twice.errorType,
      });

    const first = protocol.emit("twice", { n: 1 }, emitter);
    const request1 = await readRequest();
    assertEquals(request1.envelope.messageName, "twice");
    assertEquals(await INT.read(request1.envelope.bodyTap), 1);
    await writeResponse(await response(new Map(), 2), request1.serial);
    assertEquals(await first, 2);

    const metadata = new Map([["reply", new Uint8Array([7, 8])]]);
    let received: Map<string, Uint8Array> | undefined;
    const second = protocol.emit("twice", { n: 2 }, emitter, {
      onMetadata: (value) => received = value,
    });
    const request2 = await readRequest();
    await writeResponse(await response(metadata, 4), request2.serial);
    assertEquals(await second, 4);
    assertEquals(received, metadata);
    emitter.destroy();
  });

  it("sends a one-way call without waiting for a response", async () => {
    const { emitter, handshake, protocol, readRequest } = await start({
      requestTimeout: 100,
    });
    await handshake();
    const call = protocol.emit("notify", { n: 3 }, emitter);
    const request = await readRequest();
    assertEquals(request.envelope.messageName, "notify");
    assertEquals(await INT.read(request.envelope.bodyTap), 3);
    assertEquals(await call, undefined);
    assertEquals(emitter.destroyed, false);
    emitter.destroy();
  });

  it("pings with an empty message name and accepts an empty response", async () => {
    const { emitter, handshake, readRequest, writeResponse } = await start();
    await handshake();
    const ping = emitter.ping();
    const request = await readRequest();
    assertEquals(request.envelope.messageName, "");
    assertEquals(request.envelope.bodyTap.getPos(), request.payload.byteLength);
    await writeResponse(new Uint8Array(0), request.serial);
    assertEquals(await ping, undefined);
    assertEquals(emitter.destroyed, false);
    emitter.destroy();
  });

  it("accepts an empty ping response with Netty framing by serial", async () => {
    const { emitter, handshake, protocol, readRequest, writeResponse } =
      await start({
        framing: "netty",
      });
    await handshake();
    const twice = protocol.getMessages().get("twice")!;
    const call = protocol.emit("twice", { n: 1 }, emitter);
    const callRequest = await readRequest();
    const ping = emitter.ping();
    const pingRequest = await readRequest();
    assertEquals(pingRequest.envelope.messageName, "");
    assert(typeof pingRequest.serial === "number");
    // The ping is not the first waiting call, so its serial is what finds it.
    assertEquals(pingRequest.serial !== callRequest.serial, true);
    await writeResponse(new Uint8Array(0), pingRequest.serial);
    assertEquals(await ping, undefined);
    assertEquals(emitter.destroyed, false);
    await writeResponse(
      await encodeCallResponse({
        metadata: new Map(),
        isError: false,
        payload: 2,
        responseType: twice.responseType,
        errorType: twice.errorType,
      }),
      callRequest.serial,
    );
    assertEquals(await call, 2);
    emitter.destroy();
  });

  it("accepts an error response to a ping", async () => {
    const { emitter, handshake, readRequest, writeResponse } = await start();
    await handshake();
    const ping = emitter.ping();
    const request = await readRequest();
    // An empty metadata map and an error flag; the ping does not read the error.
    await writeResponse(new Uint8Array([0, 1]), request.serial);
    assertEquals(await ping, undefined);
    assertEquals(emitter.destroyed, false);
    emitter.destroy();
  });

  it("does not take an empty response to a call as a ping", async () => {
    const { emitter, handshake, protocol, readRequest, writeResponse } =
      await start();
    emitter.addEventListener("error", () => {});
    await handshake();
    const call = protocol.emit("twice", { n: 1 }, emitter);
    const request = await readRequest();
    await writeResponse(new Uint8Array(0), request.serial);
    const error = await assertRejects(() => call, ReadBufferError);
    assertEquals(error.name, "ReadBufferError");
    assertEquals(
      error.message,
      "Operation exceeds buffer bounds. offset=0, size=1, bufferLength=0",
    );
    assertEquals(emitter.destroyed, true);
  });

  it("does not take an empty response with the serial of no request", async () => {
    const { emitter, handshake, readRequest, writeResponse } = await start({
      framing: "netty",
    });
    emitter.addEventListener("error", () => {});
    await handshake();
    const ping = emitter.ping();
    const request = await readRequest();
    await writeResponse(new Uint8Array(0), (request.serial ?? 0) + 100);
    const error = await assertRejects(() => ping, ReadBufferError);
    assertEquals(error.name, "ReadBufferError");
    assertEquals(
      error.message,
      "Operation exceeds buffer bounds. offset=0, size=1, bufferLength=0",
    );
    assertEquals(emitter.destroyed, true);
  });

  it("stops a ping with its signal", async () => {
    const { emitter, handshake, protocol, readRequest, writeResponse } =
      await start();
    await handshake();
    const twice = protocol.getMessages().get("twice")!;
    const controller = new AbortController();
    const ping = emitter.ping({ signal: controller.signal });
    const request = await readRequest();
    const reason = new Error("stopped");
    controller.abort(reason);
    await writeResponse(
      await encodeCallResponse({
        metadata: new Map(),
        isError: false,
        payload: 2,
        responseType: twice.responseType,
        errorType: twice.errorType,
      }),
      request.serial,
    );
    const error = await assertRejects(() => ping);
    assertStrictEquals(error, reason);
    assertEquals(emitter.destroyed, false);
    emitter.destroy();
  });

  it("closes after its calls and refuses new calls and pings", async () => {
    const { emitter, handshake, protocol, readRequest, writeResponse } =
      await start();
    await handshake();
    const twice = protocol.getMessages().get("twice")!;
    const call = protocol.emit("twice", { n: 1 }, emitter);
    const request = await readRequest();
    const closing = emitter.close();
    await assertRejects(
      () => protocol.emit("twice", { n: 2 }, emitter),
      Error,
      "emitter closed",
    );
    await assertRejects(() => emitter.ping(), Error, "emitter closed");
    await new Promise((resolve) => setTimeout(resolve));
    assertEquals(emitter.destroyed, false);
    await writeResponse(
      await encodeCallResponse({
        metadata: new Map(),
        isError: false,
        payload: 2,
        responseType: twice.responseType,
        errorType: twice.errorType,
      }),
      request.serial,
    );
    assertEquals(await call, 2);
    await closing;
    assertEquals(emitter.destroyed, true);
    await assertRejects(() => emitter.ping(), Error, "emitter destroyed");
  });
});
