import { assertEquals, assertRejects, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { createType } from "../../../type/create_type.ts";
import type { ProtocolDefinition } from "../../definitions/protocol_definitions.ts";
import { frameNettyMessage } from "../../protocol/netty_framing.ts";
import type { BinaryDuplexLike } from "../../protocol/transports/transport_helpers.ts";
import { encodeHandshakeResponse } from "../../protocol/wire_format/handshake.ts";
import {
  decodeCallRequest,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { Protocol } from "../../protocol_core.ts";
import { StatefulEmitter } from "../stateful_emitter.ts";

const INT = createType("int");
const NULL = createType("null");
const ERRORS = createType(["string"]) as UnionType;
const MAX_SERIAL = 0xffff;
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

  async waitForFrames(count: number): Promise<void> {
    while (this.frames.length < count) {
      await new Promise<void>((resolve) => this.#writeWaiters.push(resolve));
    }
  }
}

/** Checks the framing of an outgoing message and returns its contents. */
function readFrame(frame: Uint8Array): { serial: number; payload: Uint8Array } {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  const serial = view.getInt32(0);
  assertEquals([view.getInt32(4), view.getInt32(8)], [1, frame.length - 12]);
  const payload = frame.slice(12);
  assertEquals(frame, frameNettyMessage(payload, serial));
  return { serial, payload };
}

async function responseBytes(
  payload: number,
  serial: number,
): Promise<Uint8Array> {
  return frameNettyMessage(
    await encodeCallResponse({
      metadata: null,
      isError: false,
      payload,
      responseType: INT,
      errorType: ERRORS,
    }),
    serial,
  );
}

async function start(protocol: Protocol) {
  const connection = new FakeConnection();
  const emitter = new StatefulEmitter(
    protocol,
    connection,
    { framing: "netty" },
    Protocol.create,
  );
  const handshake = readFrame(await connection.nextFrame());
  assertEquals(handshake.serial, 1);
  const request = await decodeCallRequest(handshake.payload, {
    requestType: NULL,
    expectHandshake: true,
  });
  assertEquals(request.messageName, "");
  assertEquals(request.metadata, new Map());
  connection.push(
    frameNettyMessage(
      await encodeHandshakeResponse({ match: "BOTH" }),
      handshake.serial,
    ),
  );
  return { connection, emitter };
}

describe("StatefulEmitter with Netty framing", () => {
  const protocol = Protocol.create(DEFINITION);
  const twice = protocol.getMessage("twice")!;
  const notify = protocol.getMessage("notify")!;

  it("frames the handshake and each request with a serial and no id metadata", async () => {
    const { connection, emitter } = await start(protocol);
    const result = emitter.send(twice, { n: 5 });
    const request = readFrame(await connection.nextFrame());
    assertEquals(request.serial, 2);
    const decoded = await decodeCallRequest(request.payload, {
      requestType: INT,
      expectHandshake: false,
    });
    assertEquals(decoded.metadata, new Map());
    assertEquals(decoded.messageName, "twice");
    assertEquals(decoded.request, 5);

    connection.push(await responseBytes(10, 2));
    assertEquals(await result, 10);
    emitter.destroy();
    connection.end();
  });

  it("matches responses by serial when they come out of order without an id", async () => {
    const { connection, emitter } = await start(protocol);
    const first = emitter.send(twice, { n: 1 });
    const second = emitter.send(twice, { n: 2 });
    const requests = [
      await connection.nextFrame(),
      await connection.nextFrame(),
    ];
    assertEquals(requests.map((frame) => readFrame(frame).serial), [2, 3]);

    connection.push(await responseBytes(20, 3));
    connection.push(await responseBytes(10, 2));
    assertEquals(await Promise.all([first, second]), [10, 20]);
    emitter.destroy();
    connection.end();
  });

  it("does not use a serial for a request stopped while it is encoded", async () => {
    const { connection, emitter } = await start(protocol);
    const controller = new AbortController();
    const reason = new Error("stop");
    const stopped = emitter.send(
      twice,
      {
        get n() {
          controller.abort(reason);
          return 1;
        },
      },
      { signal: controller.signal },
    );
    assertStrictEquals(await assertRejects(() => stopped), reason);

    const result = emitter.send(twice, { n: 2 });
    const request = readFrame(await connection.nextFrame());
    assertEquals(request.serial, 2);
    connection.push(await responseBytes(4, 2));
    assertEquals(await result, 4);
    emitter.destroy();
    connection.end();
  });

  it("writes a one-way request with a serial and resolves without a response", async () => {
    const { connection, emitter } = await start(protocol);
    const result = emitter.send(notify, { n: 1 });
    assertEquals(await result, undefined);
    const request = readFrame(await connection.nextFrame());
    assertEquals(request.serial, 2);
    const decoded = await decodeCallRequest(request.payload, {
      requestType: INT,
      expectHandshake: false,
    });
    assertEquals(decoded.messageName, "notify");
    assertEquals(decoded.metadata, new Map());
    emitter.destroy();
    connection.end();
  });

  it("fails when all serials are in use, and skips used ones after one is answered", async () => {
    const { connection, emitter } = await start(protocol);
    const calls = Array.from(
      { length: MAX_SERIAL },
      (_, n) => emitter.send(twice, { n }),
    );
    await assertRejects(
      () => emitter.send(twice, { n: 0 }),
      Error,
      `The connection has ${MAX_SERIAL} calls without a response. Use another one.`,
    );
    await connection.waitForFrames(MAX_SERIAL + 1);
    assertEquals(readFrame(connection.frames[2]).serial, 3);

    connection.push(await responseBytes(30, 3));
    assertEquals(await calls[1], 30);

    // The next serial is 2, which is still in use, so it has to skip to 3.
    const reused = emitter.send(twice, { n: 5 });
    await connection.waitForFrames(MAX_SERIAL + 2);
    assertEquals(readFrame(connection.frames.at(-1)!).serial, 3);
    connection.push(await responseBytes(50, 3));
    assertEquals(await reused, 50);

    const settled = Promise.allSettled(calls);
    emitter.destroy();
    const results = await settled;
    assertEquals(
      results.filter(({ status }) => status === "fulfilled").length,
      1,
    );
    connection.end();
  });
});
