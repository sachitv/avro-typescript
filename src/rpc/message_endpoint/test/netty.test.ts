/*
 * Connections with the framing of Netty, which has a serial for each request.
 */
import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { createType } from "../../../type/create_type.ts";
import type { ProtocolDefinition } from "../../definitions/protocol_definitions.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import { getConnectionFraming } from "../../protocol/connection_framing.ts";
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
  readHandshakeResponseFromTap,
} from "../../protocol/wire_format/handshake.ts";
import {
  decodeCallRequestEnvelope,
  decodeCallResponse,
  encodeCallRequest,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { Protocol } from "../../protocol_core.ts";

const INT = createType("int");
const NULL = createType("null");
const ERRORS = createType(["string"]) as UnionType;
const MAX_SERIAL = 65_535;
const DEFINITION: ProtocolDefinition = {
  protocol: "Counter",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
    notify: { request: [], response: "null", "one-way": true },
  },
};

async function connect() {
  const { clientFactory, accept } = createInMemoryTransportPair();
  return { client: await clientFactory(), server: await accept() };
}

/** One end of a connection, without an emitter or a listener. */
function createPeer(transport: BinaryDuplexLike) {
  const framing = getConnectionFraming({ framing: "netty" });
  const duplex = toBinaryDuplex(transport);
  const reader = new MessageReader(duplex.readable, { framing });
  const writer = new MessageWriter(duplex.writable, 100, undefined, framing);
  return {
    read: async () => (await reader.next())!,
    write: (message: Uint8Array, serial: number) =>
      writer.write(message, serial),
    close: () => duplex.writable.close(),
  };
}

/** An emitter, and a server that only does what the test says. */
async function startEmitter() {
  const protocol = Protocol.create(DEFINITION);
  const pair = await connect();
  const emitter = protocol.createEmitter(pair.client, { framing: "netty" });
  const peer = createPeer(pair.server);
  const { serial } = await peer.read();
  await peer.write(await encodeHandshakeResponse({ match: "BOTH" }), serial!);
  const response = async (n: number) =>
    await encodeCallResponse({
      metadata: null,
      isError: false,
      payload: n,
      responseType: INT,
      errorType: ERRORS,
    });
  return {
    call: (n: number) => protocol.emit("twice", { n }, emitter),
    emitter,
    handshakeSerial: serial,
    notify: () => protocol.emit("notify", {}, emitter),
    read: peer.read,
    respond: async (serial: number, n: number) =>
      await peer.write(await response(n), serial),
  };
}

describe("StatefulEmitter with Netty framing", () => {
  it("finds the call of a response by its serial", async () => {
    const { call, emitter, handshakeSerial, read, respond } =
      await startEmitter();
    assertEquals(handshakeSerial, 1);
    const calls = [call(10), call(20), call(30)];
    const requests = [await read(), await read(), await read()];
    assertEquals(requests.map(({ serial }) => serial), [2, 3, 4]);
    for (const { payload } of requests) {
      const { metadata } = await decodeCallRequestEnvelope(
        toArrayBuffer(payload),
        { expectHandshake: false },
      );
      // The serial takes its place.
      assertEquals(metadata, new Map());
    }
    // One that it does not know, and one that it has already.
    await respond(99, 1);
    await respond(4, 60);
    await respond(4, 61);
    await respond(2, 20);
    await respond(3, 40);
    assertEquals(await Promise.all(calls), [20, 40, 60]);
    emitter.destroy();
  });

  it("starts again after the largest serial, without those in use", async () => {
    const { call, emitter, notify, read, respond } = await startEmitter();
    const first = call(1);
    assertEquals((await read()).serial, 2);
    for (let serial = 3; serial <= MAX_SERIAL; serial++) {
      const sent = notify();
      assertEquals((await read()).serial, serial);
      await sent;
    }
    // The next would be that of the handshake, and then that of the first call.
    const others = [call(2), call(3)];
    assertEquals([(await read()).serial, (await read()).serial], [1, 3]);
    await respond(3, 6);
    await respond(1, 4);
    await respond(2, 2);
    assertEquals(await Promise.all([first, ...others]), [2, 4, 6]);
    emitter.destroy();
  });

  it("fails a call when all serials are in use", async () => {
    const { call, emitter, respond } = await startEmitter();
    const calls = Array.from({ length: MAX_SERIAL }, (_, n) => call(n));
    const results = Promise.allSettled(calls);
    await assertRejects(
      () => call(1),
      Error,
      "The connection has 65535 calls without a response.",
    );
    // The first call has the serial after that of the handshake.
    await respond(2, 7);
    assertEquals(await calls[0], 7);
    emitter.destroy();
    const statuses = (await results).map(({ status }) => status);
    assertEquals(statuses.indexOf("rejected"), 1);
    assertEquals(statuses.lastIndexOf("fulfilled"), 0);
  });
});

describe("StatefulListener with Netty framing", () => {
  it("repeats the serial of each request, and answers in any order", async () => {
    const release: (() => void)[] = [];
    const protocol = Protocol.create(DEFINITION).on("twice", (request) => {
      const { n } = request as { n: number };
      return new Promise((resolve) => release[n] = () => resolve(2 * n));
    }).on("notify", () => {});
    const pair = await connect();
    const listener = protocol.createListener(pair.server, {
      mode: "stateful",
      framing: "netty",
    });
    const client = createPeer(pair.client);
    const handshake = {
      clientHash: protocol.getHashBytes(),
      clientProtocol: null,
      serverHash: protocol.getHashBytes(),
    };
    const request = async (
      name: string,
      serial: number,
      n = 0,
      clientHash?: Uint8Array,
    ) =>
      await client.write(
        await encodeCallRequest({
          handshake: clientHash && { ...handshake, clientHash },
          metadata: null,
          messageName: name,
          request: name === "twice" ? n : name === "" ? null : {},
          requestType: name === "twice"
            ? INT
            : name === ""
            ? NULL
            : protocol.getMessage(name)!.requestType,
        }),
        serial,
      );
    const readMatch = async () => {
      const { payload, serial } = await client.read();
      const tap = new ReadableTap(toArrayBuffer(payload));
      return [(await readHandshakeResponseFromTap(tap)).match, serial];
    };
    const readResult = async () => {
      const { payload, serial } = await client.read();
      const response = await decodeCallResponse(toArrayBuffer(payload), {
        responseType: INT,
        errorType: ERRORS,
        expectHandshake: false,
      });
      return [response.payload, serial];
    };

    // avsc begins with the serial 0.
    await request("", 0, 0, new Uint8Array(16));
    assertEquals(await readMatch(), ["NONE", 0]);
    await request("", 5, 0, handshake.clientHash);
    assertEquals(await readMatch(), ["BOTH", 5]);

    await request("twice", -2, 1);
    await request("notify", 6);
    await request("twice", 7, 2);
    while (!release[2]) {
      await new Promise((resolve) => setTimeout(resolve));
    }
    release[2]();
    // Nothing for the one-way message.
    assertEquals(await readResult(), [4, 7]);
    release[1]();
    assertEquals(await readResult(), [2, -2]);
    await client.close();
    await listener.waitForClose();
  });

  it("closes the connection when a message is too large", async () => {
    const pair = await connect();
    const listener = Protocol.create(DEFINITION).createListener(pair.server, {
      mode: "stateful",
      framing: "netty",
      maxRequestSize: 100,
    });
    const errors: string[] = [];
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    await createPeer(pair.client).write(new Uint8Array(101), 1);
    await listener.waitForClose();
    assertEquals(errors, ["message too large: 101 bytes (max: 100)"]);
  });
});

describe("Netty framing", () => {
  it("works between an emitter and a listener", async () => {
    const seen: string[] = [];
    const protocol = Protocol.create(DEFINITION)
      .on("twice", async (request) => {
        const { n } = request as { n: number };
        if (n < 0) {
          throw new RpcError("string", "negative");
        }
        await new Promise((resolve) => setTimeout(resolve, 10 - n));
        return 2 * n;
      })
      .on("notify", () => {
        seen.push("notify");
      });
    const pair = await connect();
    const options = { framing: "netty", mode: "stateful" } as const;
    const listener = protocol.createListener(pair.server, options);
    const emitter = protocol.createEmitter(pair.client, options);
    const call = (n: number) => protocol.emit("twice", { n }, emitter);
    const numbers = Array.from({ length: 10 }, (_, n) => n);
    assertEquals(
      await Promise.all(numbers.map(call)),
      numbers.map((n) => 2 * n),
    );
    await assertRejects(() => call(-1), RpcError, "negative");
    assertEquals(await protocol.emit("notify", {}, emitter), undefined);
    assertEquals(await call(1), 2);
    assertEquals(seen, ["notify"]);
    emitter.destroy();
    await listener.waitForClose();
  });

  it("is refused if there is a connection for each request", async () => {
    const protocol = Protocol.create(DEFINITION);
    const pair = createInMemoryTransportPair();
    const text = 'The framing "netty" needs a connection that stays open.';
    assertThrows(
      () => protocol.createEmitter(pair.clientFactory, { framing: "netty" }),
      Error,
      text,
    );
    const { server } = await connect();
    assertThrows(
      () => protocol.createListener(server, { framing: "netty" }),
      Error,
      text,
    );
  });
});
