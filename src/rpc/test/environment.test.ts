/*
 * How much a client gets to know about an error of the server, in both
 * environments and over each kind of connection.
 */
import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  MessageHandler,
  MessageTransportOptions,
  ProtocolDefinition,
} from "../definitions/protocol_definitions.ts";
import { RpcError } from "../definitions/rpc_error.ts";
import { Protocol } from "../protocol_core.ts";
import { createFetchTransport } from "../protocol/transports/fetch.ts";
import { createFetchHandler } from "../protocol/transports/fetch_handler.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";

const SECRET = "postgres://admin:hunter2@db";
const URL_TEXT = "http://example.com/rpc";

function define(request: unknown, messages = {}): ProtocolDefinition {
  return {
    protocol: "P",
    messages: {
      get: { request: [{ name: "id", type: request }], response: "int" },
      log: { request: [], response: "null", "one-way": true },
      ...messages,
    },
  } as ProtocolDefinition;
}
const SERVER = define("int");
/** The server cannot read a string. */
const CLIENT = define(["int", "string"], {
  other: { request: [], response: "null" },
});

function assertIncludes(actual: unknown, expected: string) {
  assert(String(actual).includes(expected), `${actual} lacks ${expected}`);
}

/** Also ends if the time was over before the handler began. */
async function waitForAbort(signal: AbortSignal): Promise<void> {
  if (!signal.aborted) {
    await new Promise((resolve) => signal.addEventListener("abort", resolve));
  }
}

type Options = Pick<MessageTransportOptions, "environment" | "requestTimeout">;

interface Call {
  handler: MessageHandler;
  name?: string;
  request?: unknown;
  options?: Options;
}

/** Calls the server with a request and a response for each message. */
async function overHttp({ handler, name = "get", request, options }: Call) {
  const reported: Error[] = [];
  const bodies: string[] = [];
  const serve = createFetchHandler(
    Protocol.create(SERVER).on("get", handler).on("log", handler),
    { ...options, onError: (error) => reported.push(error) },
  );
  const client = Protocol.create(CLIENT);
  const emitter = client.createEmitter(createFetchTransport(URL_TEXT, {
    fetch: async (url, init) => {
      const response = await serve(new Request(url as string, init));
      bodies.push(await response.clone().text());
      return response;
    },
  }));
  const { data } = await assertRejects(
    () => client.emit(name, request ?? { id: { int: 1 } }, emitter),
    RpcError,
  );
  return { text: data, reported, sent: bodies.join() };
}

/** Calls the server over a connection that stays open. */
async function overConnection(
  { handler, name = "get", request, options }: Call,
) {
  const reported: Error[] = [];
  const server = Protocol.create(SERVER).on("get", handler).on("log", handler);
  const client = Protocol.create(CLIENT);
  const pair = createInMemoryTransportPair();
  const emitter = client.createEmitter(await pair.clientFactory());
  const listener = server.createListener(await pair.accept(), {
    ...options,
    mode: "stateful",
  });
  listener.addEventListener("error", (event) => {
    reported.push((event as ErrorEvent).error);
  });
  const error = await client.emit(name, request ?? { id: { int: 1 } }, emitter)
    .then(
      () => undefined,
      (error) => error,
    );
  emitter.destroy();
  await listener.waitForClose();
  return { text: error?.data, reported, sent: String(error?.data) };
}

const throwSecret = () => {
  throw new Error(SECRET);
};

/** What goes wrong, and what the client gets to know about it. */
const FAILURES: Record<
  string,
  Call & { production: string; development: string; reported: string }
> = {
  "an error of a handler": {
    handler: throwSecret,
    production: "internal error",
    development: SECRET,
    reported: SECRET,
  },
  "a value that is not an Error": {
    handler: () => Promise.reject(SECRET),
    production: "internal error",
    development: SECRET,
    reported: SECRET,
  },
  // String() throws for it.
  "an object without a prototype": {
    handler: () => {
      throw Object.assign(Object.create(null), { text: SECRET });
    },
    production: "internal error",
    development: SECRET,
    reported: SECRET,
  },
  "a value that cannot be looked at": {
    handler: () => {
      const fail = () => throwSecret();
      throw new Proxy({}, { get: fail, getPrototypeOf: fail, ownKeys: fail });
    },
    production: "internal error",
    development: "unknown error",
    reported: "unknown error",
  },
  "an RpcError that the message does not declare": {
    handler: () => {
      throw new RpcError("a.Other", { message: SECRET });
    },
    production: "internal error",
    development: `a.Other: ${SECRET}`,
    reported: `a.Other: ${SECRET}`,
  },
  "a request that does not fit": {
    handler: () => 1,
    request: { id: { string: SECRET } },
    production: "invalid request for message: get",
    development: "from writer type: string to reader type: int",
    reported: "invalid request for message: get",
  },
  "a response that does not fit": {
    handler: () => SECRET,
    production: "invalid response for message: get",
    development: SECRET,
    reported: "invalid response for message: get",
  },
  "a message that the server does not have": {
    handler: () => 1,
    name: "other",
    production: "unsupported message: other",
    development: "unsupported message: other",
    reported: "unsupported message: other",
  },
  "a handler that takes too long": {
    handler: () => new Promise(() => {}),
    options: { requestTimeout: 5 },
    production: "request timeout",
    development: "request timeout",
    reported: "request timeout",
  },
};

for (const [kind, call] of Object.entries({ overHttp, overConnection })) {
  describe(`the environment (${kind})`, () => {
    for (const [name, failure] of Object.entries(FAILURES)) {
      it(`decides what a client learns of ${name}`, async () => {
        for (const environment of ["production", "development"] as const) {
          const options = { ...failure.options, environment };
          const result = await call({ ...failure, options });
          assertIncludes(result.text, failure[environment]);
          assertEquals(result.reported.length, 1);
          assertIncludes(result.reported[0].message, failure.reported);
          if (environment === "production") {
            assert(!result.sent.includes(SECRET));
          }
        }
      });
    }

    it("is production by default", async () => {
      const { text, sent } = await call({ handler: throwSecret });
      assertEquals(text, "internal error");
      assert(!sent.includes(SECRET));
    });

    it("does not hide or report an error for the client", async () => {
      for (const environment of ["production", "development"] as const) {
        const { text, reported } = await call({
          handler: () => {
            throw new RpcError("string", "sold out");
          },
          options: { environment },
        });
        assertEquals([text, reported], ["sold out", []]);
      }
    });

    it("tells the server of an error after the time is over", async () => {
      for (const error of [new Error(SECRET), new RpcError("string", SECRET)]) {
        const late = Promise.withResolvers<void>();
        const { text, reported } = await call({
          handler: async (_request, _listener, { signal }) => {
            await waitForAbort(signal);
            late.resolve();
            throw error;
          },
          options: { requestTimeout: 5 },
        });
        await late.promise;
        await new Promise((resolve) => setTimeout(resolve));
        assertEquals(text, "request timeout");
        assertEquals(reported.length, 2);
        assert(reported.includes(error));
      }
    });

    it("does not report the reason of an abort twice", async () => {
      const { reported } = await call({
        handler: async (_request, _listener, { signal }) => {
          await waitForAbort(signal);
          signal.throwIfAborted();
        },
        options: { requestTimeout: 5 },
      });
      await new Promise((resolve) => setTimeout(resolve));
      assertEquals(reported.map(({ message }) => message), ["request timeout"]);
    });

    it("gives the server the details of data that does not fit", async () => {
      const { reported } = await call({ handler: () => SECRET });
      assertIncludes(String(reported[0].cause), SECRET);
    });
  });
}

describe("the environment for a one-way message", () => {
  it("decides what a client learns over HTTP", async () => {
    for (
      const [environment, expected] of [
        ["production", "internal error"],
        ["development", SECRET],
      ] as const
    ) {
      const options = { environment };
      const call = { name: "log", handler: throwSecret, options };
      const { text, reported } = await overHttp(call);
      assertEquals(text, expected);
      assertEquals(reported.map((error) => error.message), [SECRET]);
    }
  });

  it("only tells the server over a connection", async () => {
    const call = { name: "log", handler: throwSecret };
    const { text, reported } = await overConnection(call);
    assertEquals(text, undefined);
    assertEquals(reported.map((error) => error.message), [SECRET]);
  });

  it("also tells the server of an error for the client over a connection", async () => {
    const { text, reported } = await overConnection({
      name: "log",
      handler: () => {
        throw new RpcError("string", "sold out");
      },
    });
    // Nobody else would learn of it, as there is no response.
    assertEquals(text, undefined);
    assertEquals(reported.map((error) => error.message), ["sold out"]);
  });
});
