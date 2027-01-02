import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { MessageEmitter, StatelessEmitter } from "../emitter.ts";
import { Protocol } from "../../protocol_core.ts";
import { MockDuplex } from "./test_utils.ts";
import {
  decodeFramedMessage,
  frameMessage,
} from "../../protocol/wire_format/framing.ts";
import {
  decodeCallRequestEnvelope,
  encodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { encodeHandshakeResponse } from "../../protocol/wire_format/handshake.ts";

const protocol = Protocol.create({
  protocol: "TestProtocol",
  messages: {
    echo: {
      request: [{ name: "input", type: "string" }],
      response: "string",
    },
  },
});

const message = protocol.getMessages().get("echo")!;

async function responseBytes(
  metadata: Map<string, Uint8Array> = new Map(),
): Promise<Uint8Array> {
  return await encodeCallResponse({
    handshake: {
      match: "BOTH",
      serverProtocol: null,
      serverHash: null,
      meta: null,
    },
    metadata,
    isError: false,
    payload: "hello",
    responseType: message.responseType,
    errorType: message.errorType,
  });
}

function sentRequest(duplex: MockDuplex) {
  return duplex.sent[0];
}

class MinimalEmitter extends MessageEmitter {
  constructor() {
    super(protocol, {});
  }

  send(): Promise<unknown> {
    return Promise.resolve("ok");
  }

  checkOpen(): void {
    this.assertOpen();
  }
}

class WaitingEmitter extends MinimalEmitter {
  readonly gate = Promise.withResolvers<void>();

  protected override waitForCalls(): Promise<void> {
    return this.gate.promise;
  }
}

describe("MessageEmitter", () => {
  it("rejects a ping, as it cannot send one", async () => {
    const emitter = new MinimalEmitter();
    const error = await assertRejects(
      () => emitter.ping(),
      Error,
      "This emitter cannot send a ping.",
    );
    assertEquals(error.message, "This emitter cannot send a ping.");
  });

  it("closes at once when waitForCalls is not overridden", async () => {
    const emitter = new MinimalEmitter();
    emitter.checkOpen();
    const eot: number[] = [];
    emitter.addEventListener("eot", (event) => {
      eot.push((event as CustomEvent).detail.pending);
    });
    const closing = emitter.close();
    assertThrows(() => emitter.checkOpen(), Error, "emitter closed");
    await closing;
    assertEquals(emitter.destroyed, true);
    assertEquals(eot, [0]);
  });

  it("closes only after waitForCalls resolves", async () => {
    const emitter = new WaitingEmitter();
    const closing = emitter.close();
    assertThrows(() => emitter.checkOpen(), Error, "emitter closed");
    await new Promise((resolve) => setTimeout(resolve));
    assertEquals(emitter.destroyed, false);
    emitter.gate.resolve();
    await closing;
    assertEquals(emitter.destroyed, true);
  });
});

describe("MessageEmitter whose waitForCalls fails", () => {
  it("is destroyed by close, which does not fail", async () => {
    const emitter = new WaitingEmitter();
    const closing = emitter.close();
    emitter.gate.reject(new Error("a call failed"));
    await closing;
    assert(emitter.destroyed);
  });
});

describe("StatelessEmitter", () => {
  it("pings with an empty message name and ignores what follows the handshake", async () => {
    const duplex = new MockDuplex();
    const handshake = await encodeHandshakeResponse({ match: "BOTH" });
    const payload = new Uint8Array(handshake.length + 2);
    payload.set(handshake);
    payload.set([0xff, 0xff], handshake.length);
    duplex.setResponse(frameMessage(payload, { frameSize: 2048 }));
    const emitter = new StatelessEmitter(
      protocol,
      () => Promise.resolve(duplex),
      {},
      Protocol.create,
    );

    assertEquals(await emitter.ping(), undefined);
    const { payload: requestBytes } = decodeFramedMessage(
      sentRequest(duplex),
    );
    const request = await decodeCallRequestEnvelope(requestBytes, {
      expectHandshake: true,
    });
    assertEquals(request.handshake?.clientProtocol, null);
    assertEquals(request.messageName, "");
    assertEquals(request.bodyTap.getPos(), requestBytes.byteLength);
    emitter.destroy();
  });

  it("does not open a transport for a ping that is stopped", async () => {
    let opened = 0;
    const emitter = new StatelessEmitter(
      protocol,
      () => {
        opened++;
        return Promise.resolve(new MockDuplex());
      },
      {},
      Protocol.create,
    );
    const reason = new Error("stopped");
    const error = await assertRejects(
      () => emitter.ping({ signal: AbortSignal.abort(reason) }),
      Error,
      "stopped",
    );
    assertStrictEquals(error, reason);
    assertEquals(opened, 0);
    emitter.destroy();
  });

  it("retries a ping handshake with the client protocol", async () => {
    const transports = [new MockDuplex(), new MockDuplex()];
    transports[0].setResponse(
      frameMessage(await encodeHandshakeResponse({ match: "NONE" }), {
        frameSize: 2048,
      }),
    );
    transports[1].setResponse(
      frameMessage(await encodeHandshakeResponse({ match: "BOTH" }), {
        frameSize: 2048,
      }),
    );
    let opened = 0;
    const emitter = new StatelessEmitter(
      protocol,
      () => Promise.resolve(transports[opened++]),
      {},
      Protocol.create,
    );

    await emitter.ping();
    assertEquals(opened, 2);
    const requests = await Promise.all(
      transports.map(async (duplex) => {
        const { payload } = decodeFramedMessage(sentRequest(duplex));
        return await decodeCallRequestEnvelope(payload, {
          expectHandshake: true,
        });
      }),
    );
    assertEquals(requests.map((request) => request.messageName), ["", ""]);
    assertEquals(
      requests.map((request) => request.handshake?.clientProtocol ?? null),
      [null, protocol.toString()],
    );
    emitter.destroy();
  });

  it("passes response metadata to a call's callback", async () => {
    const duplex = new MockDuplex();
    const metadata = new Map([["reply", new Uint8Array([7, 8])]]);
    duplex.setResponse(
      frameMessage(await responseBytes(metadata), { frameSize: 2048 }),
    );
    const emitter = new StatelessEmitter(
      protocol,
      () => Promise.resolve(duplex),
      {},
      Protocol.create,
    );
    let received: Map<string, Uint8Array> | undefined;
    assertEquals(
      await emitter.send(message, { input: "x" }, {
        onMetadata: (value) => received = value,
      }),
      "hello",
    );
    assertEquals(received, metadata);
    emitter.destroy();
  });

  it("waits for its calls and refuses new ones while closing", async () => {
    const duplex = new MockDuplex();
    const response = Promise.withResolvers<Uint8Array | null>();
    duplex.readable = { read: () => response.promise };
    const emitter = new StatelessEmitter(
      protocol,
      () => Promise.resolve(duplex),
      {},
      Protocol.create,
    );
    const call = emitter.send(message, { input: "x" });

    const closing = emitter.close();
    await assertRejects(
      () => emitter.send(message, { input: "y" }),
      Error,
      "emitter closed",
    );
    await assertRejects(() => emitter.ping(), Error, "emitter closed");
    await new Promise((resolve) => setTimeout(resolve));
    assertEquals(emitter.destroyed, false);

    response.resolve(
      frameMessage(await responseBytes(), { frameSize: 2048 }),
    );
    assertEquals(await call, "hello");
    await closing;
    assert(emitter.destroyed);
  });
});
