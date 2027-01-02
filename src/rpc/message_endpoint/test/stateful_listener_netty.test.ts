import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { createType } from "../../../type/create_type.ts";
import type {
  MessageTransportOptions,
  ProtocolDefinition,
} from "../../definitions/protocol_definitions.ts";
import { frameNettyMessage } from "../../protocol/netty_framing.ts";
import { toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import type { BinaryDuplexLike } from "../../protocol/transports/transport_helpers.ts";
import {
  encodeHandshakeRequest,
  readHandshakeResponseFromTap,
} from "../../protocol/wire_format/handshake.ts";
import {
  decodeCallResponse,
  encodeCallRequest,
} from "../../protocol/wire_format/messages.ts";
import { Protocol } from "../../protocol_core.ts";
import { StatefulListener } from "../stateful_listener.ts";

const INT = createType("int");
const ERRORS = createType(["string"]) as UnionType;
const DEFINITION: ProtocolDefinition = {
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

class FakeConnection implements BinaryDuplexLike {
  readonly frames: Uint8Array[] = [];
  #frameIndex = 0;
  #incoming: Uint8Array[] = [];
  #readWaiters: ((chunk: Uint8Array | null) => void)[] = [];
  #writeWaiters: (() => void)[] = [];
  #ended = false;

  readonly readable = {
    read: (): Promise<Uint8Array | null> => {
      const chunk = this.#incoming.shift();
      if (chunk) {
        return Promise.resolve(chunk);
      }
      if (this.#ended) {
        return Promise.resolve(null);
      }
      return new Promise((resolve) => this.#readWaiters.push(resolve));
    },
    cancel: (): Promise<void> => {
      this.end();
      return Promise.resolve();
    },
  };

  readonly writable = {
    write: (chunk: Uint8Array): Promise<void> => {
      this.frames.push(chunk);
      for (const resolve of this.#writeWaiters.splice(0)) {
        resolve();
      }
      return Promise.resolve();
    },
    close: (): Promise<void> => Promise.resolve(),
  };

  push(chunk: Uint8Array): void {
    const resolve = this.#readWaiters.shift();
    if (resolve) {
      resolve(chunk);
    } else {
      this.#incoming.push(chunk);
    }
  }

  end(): void {
    this.#ended = true;
    for (const resolve of this.#readWaiters.splice(0)) {
      resolve(null);
    }
  }

  async nextFrame(): Promise<Uint8Array> {
    while (this.frames.length <= this.#frameIndex) {
      await new Promise<void>((resolve) => this.#writeWaiters.push(resolve));
    }
    return this.frames[this.#frameIndex++];
  }
}

/** Checks the framing of an incoming message and returns its contents. */
function readFrame(frame: Uint8Array): { serial: number; payload: Uint8Array } {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  const serial = view.getInt32(0);
  assertEquals([view.getInt32(4), view.getInt32(8)], [1, frame.length - 12]);
  const payload = frame.slice(12);
  assertEquals(frame, frameNettyMessage(payload, serial));
  return { serial, payload };
}

function metadataWithId(id: number): Map<string, Uint8Array> {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, id);
  return new Map([["id", bytes]]);
}

function handshake(protocol: Protocol) {
  return {
    clientHash: protocol.getHashBytes(),
    clientProtocol: null,
    serverHash: protocol.getHashBytes(),
  };
}

function startListener(
  protocol: Protocol,
  options: MessageTransportOptions = {},
) {
  const connection = new FakeConnection();
  const listener = new StatefulListener(
    protocol,
    connection,
    { framing: "netty", ...options },
    Protocol.create,
  );
  const errors: string[] = [];
  listener.addEventListener("error", (event) => {
    errors.push((event as ErrorEvent).error.message);
  });
  return { connection, errors, listener };
}

async function readHandshake(connection: FakeConnection) {
  const { payload, serial } = readFrame(await connection.nextFrame());
  const tap = new ReadableTap(toArrayBuffer(payload));
  const response = await readHandshakeResponseFromTap(tap);
  assertEquals(tap.getPos(), payload.byteLength);
  return { match: response.match, serial };
}

async function readResponse(
  connection: FakeConnection,
  expectHandshake = false,
) {
  const { payload, serial } = readFrame(await connection.nextFrame());
  const response = await decodeCallResponse(payload, {
    responseType: INT,
    errorType: ERRORS,
    expectHandshake,
  });
  return { ...response, serial };
}

async function encodeRequest(
  protocol: Protocol,
  messageName: string,
  request: unknown,
  serial: number,
  {
    handshake: requestHandshake,
    metadata = null,
  }: {
    handshake?: ReturnType<typeof handshake>;
    metadata?: Map<string, Uint8Array> | null;
  } = {},
) {
  const message = protocol.getMessage(messageName)!;
  return frameNettyMessage(
    await encodeCallRequest({
      handshake: requestHandshake,
      metadata,
      messageName,
      request,
      requestType: message.requestType,
    }),
    serial,
  );
}

describe("StatefulListener with Netty framing", () => {
  it("answers a request that carries the handshake with its serial and id", async () => {
    const protocol = Protocol.create(DEFINITION).on(
      "twice",
      (request) => (request as { n: number }).n * 2,
    );
    const { connection, errors, listener } = startListener(protocol);
    connection.push(
      await encodeRequest(protocol, "twice", { n: 3 }, 7, {
        handshake: handshake(protocol),
        metadata: metadataWithId(-7),
      }),
    );
    const first = await readResponse(connection, true);
    assertEquals(first.handshake?.match, "BOTH");
    assertEquals(first.metadata, metadataWithId(-7));
    assertEquals([first.serial, first.payload], [7, 6]);

    connection.push(
      await encodeRequest(protocol, "twice", { n: 4 }, 8),
    );
    const second = await readResponse(connection);
    assertEquals(second.handshake, undefined);
    assertEquals(second.metadata, new Map());
    assertEquals([second.serial, second.payload], [8, 8]);
    connection.end();
    await listener.waitForClose();
    assertEquals(errors, []);
  });

  it("answers a handshake that is alone with its serial and keeps request ids", async () => {
    const protocol = Protocol.create(DEFINITION).on(
      "twice",
      (request) => (request as { n: number }).n * 2,
    );
    const { connection, errors, listener } = startListener(protocol);
    connection.push(
      frameNettyMessage(
        await encodeHandshakeRequest(handshake(protocol)),
        5,
      ),
    );
    assertEquals(await readHandshake(connection), { match: "BOTH", serial: 5 });

    connection.push(
      await encodeRequest(protocol, "twice", { n: 2 }, 6, {
        metadata: metadataWithId(-7),
      }),
    );
    const response = await readResponse(connection);
    assertEquals(response.metadata, metadataWithId(-7));
    assertEquals([response.serial, response.payload], [6, 4]);
    connection.end();
    await listener.waitForClose();
    assertEquals(errors, []);
  });

  it("answers a refused handshake with the serial of its request, without handling it", async () => {
    let handled = 0;
    const protocol = Protocol.create(DEFINITION).on("twice", (request) => {
      handled++;
      return (request as { n: number }).n;
    });
    const { connection, errors, listener } = startListener(protocol);
    const unknown = {
      ...handshake(protocol),
      clientHash: new Uint8Array(16),
    };
    connection.push(
      await encodeRequest(protocol, "twice", { n: 3 }, 4, {
        handshake: unknown,
        metadata: metadataWithId(-7),
      }),
    );
    assertEquals(
      await readHandshake(connection),
      { match: "NONE", serial: 4 },
    );
    assertEquals(handled, 0);

    connection.push(
      frameNettyMessage(
        await encodeHandshakeRequest(handshake(protocol)),
        5,
      ),
    );
    assertEquals(await readHandshake(connection), { match: "BOTH", serial: 5 });
    connection.end();
    await listener.waitForClose();
    assertEquals(handled, 0);
    assertEquals(errors, []);
  });

  it("closes the connection after the client sends its protocol refused twice", async () => {
    const protocol = Protocol.create(DEFINITION);
    const { connection, errors, listener } = startListener(protocol);
    const unknown = {
      ...handshake(protocol),
      clientHash: new Uint8Array(16),
      clientProtocol: "not a protocol",
    };
    for (const serial of [1, 2]) {
      connection.push(
        frameNettyMessage(await encodeHandshakeRequest(unknown), serial),
      );
      assertEquals(
        await readHandshake(connection),
        { match: "NONE", serial },
      );
    }
    connection.end();
    await listener.waitForClose();
    assertEquals(errors, ["The protocol of the client was refused again."]);
  });

  it("gives the first message to a request decoder that the caller has", async () => {
    const protocol = Protocol.create(DEFINITION);
    const calls: number[] = [];
    const { connection, errors, listener } = startListener(protocol, {
      requestDecoder: (buffer) => {
        calls.push(buffer.byteLength);
        return Promise.resolve({
          metadata: new Map(),
          messageName: "",
          bodyTap: new ReadableTap(toArrayBuffer(new Uint8Array())),
        });
      },
    });
    const payload = await encodeHandshakeRequest(handshake(protocol));
    connection.push(frameNettyMessage(payload, 9));
    connection.end();
    await listener.waitForClose();
    assertEquals(calls, [payload.byteLength]);
    assertEquals(errors, ["missing handshake request"]);
    assertEquals(connection.frames, []);
  });

  it("repeats each request's serial, answers out of order and skips one-way responses", async () => {
    const release: Record<number, () => void> = {};
    const started: number[] = [];
    let allStarted = () => {};
    const bothStarted = new Promise<void>((resolve) => {
      allStarted = resolve;
    });
    let notified = 0;
    const protocol = Protocol.create(DEFINITION)
      .on("twice", (request) => {
        const { n } = request as { n: number };
        started.push(n);
        if (started.length === 2) {
          allStarted();
        }
        return new Promise((resolve) => {
          release[n] = () => resolve(2 * n);
        });
      })
      .on("notify", () => {
        notified++;
      });
    const { connection, errors, listener } = startListener(protocol);
    connection.push(
      frameNettyMessage(
        await encodeHandshakeRequest(handshake(protocol)),
        1,
      ),
    );
    await readHandshake(connection);

    connection.push(await encodeRequest(protocol, "twice", { n: 1 }, 2));
    connection.push(await encodeRequest(protocol, "notify", { n: 0 }, 3));
    connection.push(await encodeRequest(protocol, "twice", { n: 2 }, 4));
    await bothStarted;
    release[2]();
    release[1]();

    const first = await readResponse(connection);
    const second = await readResponse(connection);
    assertEquals([first.serial, first.payload], [4, 4]);
    assertEquals([second.serial, second.payload], [2, 2]);
    assertEquals(notified, 1);
    connection.end();
    await listener.waitForClose();
    // The handshake, and one response for each call, but none for notify.
    assertEquals(connection.frames.length, 3);
    assertEquals(errors, []);
  });
});
