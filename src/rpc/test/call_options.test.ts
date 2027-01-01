/*
 * Ways to stop a call, and the metadata of requests and responses.
 */
import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  CallOptions,
  MessageHandler,
  MessageTransportOptions,
} from "../definitions/protocol_definitions.ts";
import { RpcError } from "../definitions/rpc_error.ts";
import { Protocol } from "../protocol_core.ts";
import { createFetchTransport } from "../protocol/transports/fetch.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";
import type {
  BinaryDuplexLike,
  BinaryReadable,
  BinaryWritable,
  StatelessTransportFactory,
} from "../protocol/transports/transport_helpers.ts";

const DEFINITION = {
  protocol: "P",
  messages: { get: { request: [], response: "int" } },
};
const never = () => new Promise<never>(() => {});

/** Connects a client to a server with the handler. */
function connect(
  handler: MessageHandler,
  { client = {}, server = {} }: {
    client?: MessageTransportOptions;
    server?: MessageTransportOptions;
  } = {},
) {
  const protocol = Protocol.create(DEFINITION).on("get", handler);
  const pair = createInMemoryTransportPair();
  const errors: string[] = [];
  const emitter = protocol.createEmitter(async () => {
    const duplex = await pair.clientFactory();
    const listener = protocol.createListener(await pair.accept(), server);
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    return duplex;
  }, client);
  const call = (options?: CallOptions) =>
    protocol.emit("get", {}, emitter, options);
  return { call, emitter, errors };
}

function callOver(
  factory: StatelessTransportFactory,
  options?: CallOptions,
  emitterOptions?: MessageTransportOptions,
) {
  const protocol = Protocol.create(DEFINITION);
  const emitter = protocol.createEmitter(factory, emitterOptions);
  return protocol.emit("get", {}, emitter, options);
}

describe("the time limit of a listener", () => {
  it("fails a call whose handler takes too long, and tells the handler", async () => {
    let signal: AbortSignal | undefined;
    const { call, errors } = connect((_request, _listener, context) => {
      signal = context.signal;
      return never();
    }, { server: { requestTimeout: 20 } });
    await assertRejects(call, RpcError, "request timeout");
    assert(signal?.aborted);
    assertEquals(errors, ["request timeout"]);
  });

  it("stops reading a request that does not end", async () => {
    let reason: unknown;
    let closed = false;
    const listener = Protocol.create(DEFINITION).createListener({
      readable: {
        read: never,
        cancel(why: unknown) {
          reason = why;
          return Promise.resolve();
        },
      },
      writable: {
        write: () => Promise.reject(new Error("nothing to write")),
        close() {
          closed = true;
          return Promise.resolve();
        },
      },
    }, { requestTimeout: 20 });
    await listener.waitForClose();
    assertEquals((reason as Error).message, "request timeout");
    assert(closed);
  });

  it("stops waiting for a client that does not take the response", async () => {
    const protocol = Protocol.create(DEFINITION).on("get", () => 7);
    for (const hanging of ["write", "close"]) {
      const pair = createInMemoryTransportPair();
      const signal = AbortSignal.timeout(50);
      const call = callOver(pair.clientFactory, { signal });
      const failed = hanging === "write"
        ? assertRejects(() => call, DOMException)
        : call;
      const server = await pair.accept();
      const writable = server.writable as BinaryWritable;
      const listener = protocol.createListener({
        readable: server.readable,
        writable: {
          write: (chunk) =>
            hanging === "write" ? never() : writable.write(chunk),
          close: never,
        },
      }, { requestTimeout: 20 });
      const errors: string[] = [];
      listener.addEventListener("error", (event) => {
        errors.push((event as ErrorEvent).error.message);
      });
      await listener.waitForClose();
      assertEquals(errors, ["The client did not take the response in time."]);
      await failed;
    }
  });

  it("cancels what follows the request", async () => {
    const protocol = Protocol.create(DEFINITION).on("get", () => 7);
    const pair = createInMemoryTransportPair();
    const call = callOver(pair.clientFactory);
    const server = await pair.accept();
    const readable = server.readable as BinaryReadable;
    let cancelled = false;
    const listener = protocol.createListener({
      readable: {
        read: () => readable.read(),
        cancel: () => {
          cancelled = true;
          return Promise.resolve();
        },
      },
      writable: server.writable,
    });
    assertEquals(await call, 7);
    await listener.waitForClose();
    assert(cancelled);
  });

  it("does not matter to a call that is in time", async () => {
    let signal: AbortSignal | undefined;
    for (const requestTimeout of [1000, Infinity]) {
      const { call, errors } = connect((_request, _listener, context) => {
        signal = context.signal;
        return 7;
      }, { server: { requestTimeout } });
      assertEquals(await call(), 7);
      assert(!signal?.aborted);
      assertEquals(errors, []);
    }
  });
});

describe("a listener whose client has gone", () => {
  it("reports that as an error", async () => {
    const protocol = Protocol.create(DEFINITION).on("get", () => 7);
    const pair = createInMemoryTransportPair();
    const call = callOver(pair.clientFactory);
    const { readable } = await pair.accept();
    const gone = () => Promise.reject(new Error("gone"));
    const errors: string[] = [];
    const listener = protocol.createListener({
      readable,
      writable: { write: gone, close: gone },
    });
    listener.addEventListener("error", (event) => {
      errors.push((event as ErrorEvent).error.message);
    });
    await listener.waitForClose();
    assertEquals(errors, ["gone"]);
    void call;
  });
});

describe("a call", () => {
  it("fails when it takes longer than the limit of the emitter", async () => {
    const { call } = connect(never, { client: { requestTimeout: 20 } });
    const error = await assertRejects(call, DOMException, "longer than 20 ms");
    assertEquals(error.name, "TimeoutError");
  });

  it("fails with the reason of its signal", async () => {
    const controller = new AbortController();
    const { call } = connect(() => {
      controller.abort(new Error("stop"));
      return never();
    });
    await assertRejects(
      () => call({ signal: controller.signal }),
      Error,
      "stop",
    );
  });

  it("is not sent when its signal is aborted already", async () => {
    let handled = false;
    const { call } = connect(() => {
      handled = true;
      return 7;
    });
    const signal = AbortSignal.abort(new Error("stop"));
    await assertRejects(() => call({ signal }), Error, "stop");
    assert(!handled);
  });

  it("does not matter to other calls of the emitter when it is stopped", async () => {
    const controller = new AbortController();
    let answer!: (value: number) => void;
    const answers = [never(), new Promise((resolve) => answer = resolve)];
    const { call } = connect(() => answers.shift());
    const first = call({ signal: controller.signal });
    const second = call();
    while (answers.length > 0) {
      await new Promise((resolve) => setTimeout(resolve));
    }
    controller.abort(new Error("stop"));
    await assertRejects(() => first, Error, "stop");
    answer(7);
    assertEquals(await second, 7);
  });

  it("fails when an event listener or a callback stops it", async () => {
    const { call, emitter } = connect(() => 7);
    const controller = new AbortController();
    const stop = () => controller.abort(new Error("stop"));
    const options = { signal: controller.signal, onMetadata: stop };
    await assertRejects(() => call(options), Error, "stop");

    emitter.addEventListener("handshake", () => emitter.destroy());
    await assertRejects(() => call(), Error, "emitter destroyed");
  });

  it("is not sent again when it is stopped after the first request", async () => {
    const client = Protocol.create(DEFINITION);
    const server = Protocol.create({
      ...DEFINITION,
      types: [{ name: "X", type: "fixed", size: 1 }],
    }).on("get", () => 7);
    const pair = createInMemoryTransportPair();
    let connections = 0;
    const emitter = client.createEmitter(async () => {
      connections++;
      const duplex = await pair.clientFactory();
      server.createListener(await pair.accept());
      return duplex;
    });
    const controller = new AbortController();
    emitter.addEventListener("handshake", () => controller.abort());
    await assertRejects(
      () => client.emit("get", {}, emitter, { signal: controller.signal }),
      DOMException,
    );
    await new Promise((resolve) => setTimeout(resolve, 5));
    assertEquals(connections, 1);
  });

  it("fails when the emitter is destroyed", async () => {
    const { call, emitter } = connect(never);
    const calls = [call(), call()];
    emitter.destroy();
    for (const result of calls) {
      await assertRejects(() => result, Error, "emitter destroyed");
    }
  });
});

describe("the transport of a call that is stopped", () => {
  /** A transport that never answers, and records how it is closed. */
  function createSilent() {
    const reasons: string[] = [];
    const record = (side: string) => (reason: unknown) => {
      reasons.push(`${side}: ${(reason as Error).message}`);
      return Promise.resolve();
    };
    const duplex: BinaryDuplexLike = {
      readable: { read: never, cancel: record("cancel") },
      writable: {
        write: () => Promise.resolve(),
        close: () => Promise.resolve(),
        abort: record("abort"),
      },
    };
    return { duplex, reasons };
  }

  it("is closed", async () => {
    const { duplex, reasons } = createSilent();
    const controller = new AbortController();
    const call = callOver(() => Promise.resolve(duplex), {
      signal: controller.signal,
    });
    setTimeout(() => controller.abort(new Error("stop")), 5);
    await assertRejects(() => call, Error, "stop");
    await Promise.resolve();
    assertEquals(reasons, ["cancel: stop", "abort: stop"]);
  });

  it("is closed when the emitter is destroyed", async () => {
    const { duplex, reasons } = createSilent();
    const protocol = Protocol.create(DEFINITION);
    const emitter = protocol.createEmitter(() => Promise.resolve(duplex));
    const call = protocol.emit("get", {}, emitter);
    const failed = assertRejects(() => call, Error, "emitter destroyed");
    await new Promise((resolve) => setTimeout(resolve));
    emitter.destroy();
    await failed;
    await Promise.resolve();
    assertEquals(reasons, [
      "cancel: emitter destroyed",
      "abort: emitter destroyed",
    ]);
  });

  it("is also closed when it opens later, and nothing is sent", async () => {
    const { duplex, reasons } = createSilent();
    let sent = false;
    (duplex.writable as { write: unknown }).write = () => {
      sent = true;
      return Promise.resolve();
    };
    let open!: (duplex: BinaryDuplexLike) => void;
    const opening = new Promise<BinaryDuplexLike>((resolve) => open = resolve);
    const call = callOver(() => opening, undefined, { requestTimeout: 5 });
    await assertRejects(() => call, DOMException, "longer than 5 ms");
    open(duplex);
    await new Promise((resolve) => setTimeout(resolve));
    assertEquals(reasons.length, 2);
    assert(!sent);
  });

  it("aborts the request when it is that of fetch", async () => {
    for (const external of [undefined, new AbortController().signal]) {
      let signal: AbortSignal | null | undefined;
      const factory = createFetchTransport("http://example.com", {
        init: { signal: external },
        fetch: (_url, init) => {
          signal = init!.signal;
          return never();
        },
      });
      await assertRejects(
        () => callOver(factory, undefined, { requestTimeout: 20 }),
        DOMException,
        "longer than 20 ms",
      );
      await Promise.resolve();
      assert(signal?.aborted);
    }
  });
});

describe("the signal in the options of fetch", () => {
  it("still stops the request", async () => {
    const controller = new AbortController();
    const factory = createFetchTransport("http://example.com", {
      init: { signal: controller.signal },
      fetch: (_url, init) =>
        new Promise((_, reject) => {
          const signal = init!.signal!;
          signal.addEventListener("abort", () => reject(signal.reason));
        }),
    });
    const call = callOver(factory);
    setTimeout(() => controller.abort(new Error("stop")), 5);
    await assertRejects(() => call, Error, "stop");
  });
});

describe("metadata", () => {
  const bytes = (...values: number[]) => new Uint8Array(values);

  it("goes from the caller to the handler, and back", async () => {
    let received: Map<string, Uint8Array> | undefined;
    const { call } = connect((_request, _listener, context) => {
      received = structuredClone(context.metadata);
      // This is the handler's own map.
      context.metadata.get("id")!.fill(5);
      context.metadata.delete("id");
      context.responseMetadata.set("cost", bytes(2)).set("id", bytes(9));
      return 7;
    });
    let response: Map<string, Uint8Array> | undefined;
    const result = await call({
      metadata: { trace: bytes(1), id: bytes(8) },
      onMetadata: (metadata) => response = metadata,
    });
    assertEquals(result, 7);
    const id = bytes(0, 0, 0, 1);
    assertEquals(received, new Map([["trace", bytes(1)], ["id", id]]));
    assertEquals(response, new Map([["cost", bytes(2)], ["id", id]]));
  });

  it("can be anything that gives entries, also for a second request", async () => {
    /** Calls a server that does not know the client yet, which takes two requests. */
    const callNewServer = async (metadata: CallOptions["metadata"]) => {
      const server = Protocol.create({
        ...DEFINITION,
        types: [{ name: "X", type: "fixed", size: 1 }],
      });
      let received: unknown;
      server.on("get", (_request, _listener, { metadata }) => {
        received = metadata.get("trace");
        return 7;
      });
      const pair = createInMemoryTransportPair();
      let connections = 0;
      await callOver(async () => {
        connections++;
        const duplex = await pair.clientFactory();
        server.createListener(await pair.accept());
        return duplex;
      }, { metadata });
      assertEquals(connections, 2);
      return received;
    };
    const entries: [string, Uint8Array][] = [["trace", bytes(1)]];
    for (
      const metadata of [
        entries,
        new Map(entries),
        new Map(entries).entries(),
        Object.fromEntries(entries),
      ]
    ) {
      assertEquals(await callNewServer(metadata), bytes(1));
    }
    const wrong = { trace: "1" as unknown as Uint8Array };
    await assertRejects(() => callNewServer(wrong), TypeError, "trace");
  });

  it("also comes with an error", async () => {
    const { call } = connect((_request, _listener, context) => {
      context.responseMetadata.set("cost", bytes(2));
      throw new RpcError("string", "boom");
    });
    let cost: Uint8Array | undefined;
    await assertRejects(
      () => call({ onMetadata: (metadata) => cost = metadata.get("cost") }),
      RpcError,
      "boom",
    );
    assertEquals(cost, bytes(2));
  });
});
