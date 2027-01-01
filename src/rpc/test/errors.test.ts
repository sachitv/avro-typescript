/*
 * What a client gets when a message fails, and when it only seems to.
 */
import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type {
  MessageHandler,
  ProtocolDefinition,
} from "../definitions/protocol_definitions.ts";
import { RpcError } from "../definitions/rpc_error.ts";
import { Protocol } from "../protocol_core.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";

const BAD = {
  name: "Bad",
  type: "error",
  fields: [{ name: "code", type: "int" }],
};
const DEFINITION = {
  protocol: "P",
  namespace: "a.b",
  types: [BAD],
  messages: {
    get: { request: [], response: "int", errors: ["Bad"] },
    report: {
      request: [],
      response: {
        name: "Report",
        type: "record",
        fields: [{ name: "message", type: "string" }],
      },
    },
    nothing: { request: [], response: "null" },
    log: { request: [], response: "null", "one-way": true },
  },
} satisfies ProtocolDefinition;

/** Calls a message that the handler answers, and collects the server's errors. */
async function call(
  name: string,
  handler: MessageHandler,
  clientDefinition: ProtocolDefinition = DEFINITION,
) {
  const server = Protocol.create(DEFINITION).on(name, handler);
  const client = Protocol.create(clientDefinition);
  const pair = createInMemoryTransportPair();
  const serverErrors: Error[] = [];
  const emitter = client.createEmitter(async () => {
    const duplex = await pair.clientFactory();
    const listener = server.createListener(await pair.accept());
    listener.addEventListener("error", (event) => {
      serverErrors.push((event as ErrorEvent).error);
    });
    return duplex;
  });
  let error: unknown;
  const result = await client.emit(name, {}, emitter).catch((err) => {
    error = err;
  });
  return { error, result, serverErrors };
}

function assertRpcError(error: unknown, type: string, data: unknown) {
  assert(error instanceof RpcError);
  assertEquals([error.type, error.data], [type, data]);
}

describe("a handler that throws", () => {
  it("fails the call with an error that the message declares", async () => {
    for (
      const thrown of [
        new RpcError("a.b.Bad", { code: 7 }),
        { "a.b.Bad": { code: 7 } },
      ]
    ) {
      const { error, serverErrors } = await call("get", () => {
        throw thrown;
      });
      assertRpcError(error, "a.b.Bad", { code: 7 });
      assertEquals(serverErrors, []);
    }
  });

  it("fails the call with a string for any other error", async () => {
    const { error } = await call(
      "get",
      () => Promise.reject(new TypeError("boom")),
    );
    assertRpcError(error, "string", "boom");
  });

  it("fails a one-way call too", async () => {
    const { error } = await call("log", () => {
      throw new Error("boom");
    });
    assertRpcError(error, "string", "boom");
  });

  it("gives a client its own version of the error", async () => {
    const fields = [...BAD.fields, {
      name: "text",
      type: "string",
      default: "?",
    }];
    const { error } = await call("get", () => {
      throw new RpcError("a.b.Bad", { code: 7 });
    }, { ...DEFINITION, types: [{ ...BAD, fields }] });
    assertRpcError(error, "a.b.Bad", { code: 7, text: "?" });
  });

  it("gives a client the error if only the responses are not compatible", async () => {
    const definition = {
      ...DEFINITION,
      messages: { get: { ...DEFINITION.messages.get, response: "string" } },
    };
    const failed = await call("get", () => {
      throw new RpcError("a.b.Bad", { code: 7 });
    }, definition);
    assertRpcError(failed.error, "a.b.Bad", { code: 7 });
    const { error } = await call("get", () => 7, definition);
    assert(error instanceof Error && !(error instanceof RpcError));
  });
});

describe("a handler that returns", () => {
  it("does not fail the call, whatever the value looks like", async () => {
    // Each has the one field of the response.
    for (
      const value of [
        new Error("fine"),
        new RpcError("string", "fine"),
        { message: "fine" },
      ]
    ) {
      const { result, error } = await call("report", () => value);
      assertEquals([result, error], [{ message: "fine" }, undefined]);
    }
  });

  it("does not have to return null", async () => {
    for (const [name, expected] of [["nothing", null], ["log", undefined]]) {
      const { result, error, serverErrors } = await call(name!, () => {});
      assertEquals([result, error, serverErrors], [expected, undefined, []]);
    }
  });

  it("fails the call when the response is not valid", async () => {
    const { error, serverErrors } = await call("get", () => "secret");
    const text = "invalid response for message: get";
    assertRpcError(error, "string", text);
    assertEquals(serverErrors.map((error) => error.message), [text]);
    assert(String(serverErrors[0].cause).includes("secret"));
  });
});

describe("a call to a message without a handler", () => {
  it("fails", async () => {
    const protocol = Protocol.create(DEFINITION);
    const pair = createInMemoryTransportPair();
    const emitter = protocol.createEmitter(pair.clientFactory);
    pair.accept().then((duplex) => protocol.createListener(duplex));
    await assertRejects(
      () => protocol.emit("get", {}, emitter),
      RpcError,
      "unsupported message: get",
    );
  });
});
