import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../../type/create_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import type {
  MessageListener,
  MessageTransportOptions,
  ProtocolDefinition,
} from "../../definitions/protocol_definitions.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import { Protocol } from "../../protocol_core.ts";
import { toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import {
  type CallRequestEnvelope,
  decodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { type HandleOptions, RequestHandler } from "../request_handler.ts";

const SECRET = "postgres://admin:hunter2@db";
const DEVELOPMENT = { environment: "development" } as const;

const definition: ProtocolDefinition = {
  protocol: "P",
  messages: {
    echo: {
      request: [{ name: "text", type: "string" }],
      response: "string",
    },
    count: { request: [], response: "int" },
    notify: { request: [], response: "null", "one-way": true },
  },
};

function setup(
  options: MessageTransportOptions = {},
  onError?: (error: unknown) => void,
) {
  const protocol = Protocol.create(definition);
  const listener: MessageListener = { protocol };
  const errors: unknown[] = [];
  const handler = new RequestHandler(
    listener,
    options,
    Protocol.create,
    (error) => {
      errors.push(error);
      onError?.(error);
    },
  );
  return { protocol, handler, errors };
}

async function envelope(
  protocol: Protocol,
  messageName: string,
  request: unknown = {},
  metadata: Map<string, Uint8Array> = new Map(),
): Promise<CallRequestEnvelope> {
  const message = protocol.getMessage(messageName);
  const body = message
    ? await message.requestType.toBuffer(request as Record<string, unknown>)
    : new Uint8Array(0);
  return {
    messageName,
    metadata,
    bodyTap: new ReadableTap(toArrayBuffer(body)),
  };
}

async function call(
  handler: RequestHandler,
  protocol: Protocol,
  messageName: string,
  request: unknown = {},
  signal?: AbortSignal,
  options: Omit<HandleOptions, "signal"> = {},
): Promise<Uint8Array> {
  return await handler.handle(
    await envelope(protocol, messageName, request),
    { signal: signal ?? new AbortController().signal, ...options },
  );
}

async function assertError(
  protocol: Protocol,
  messageName: string,
  response: Uint8Array,
  text: string,
) {
  const message = protocol.getMessage(messageName);
  const decoded = await decodeCallResponse(response, {
    responseType: message?.responseType ?? createType("null"),
    errorType: message?.errorType ?? createType(["string"]),
  });
  assertEquals(decoded.isError, true);
  assertEquals(decoded.payload, { string: text });
  return decoded;
}

function failOnAbort(protocol: Protocol, error: unknown) {
  const started = Promise.withResolvers<void>();
  const holder: { handled?: Promise<unknown> } = {};
  protocol.on("echo", (_request, _listener, { signal }) => {
    started.resolve();
    holder.handled = new Promise<void>((resolve) => {
      signal.addEventListener("abort", () => resolve(), { once: true });
    }).then(() => {
      throw error;
    });
    return holder.handled;
  });
  return { started: started.promise, holder };
}

describe("RequestHandler environment", () => {
  it("is production by default and hides a handler error", async () => {
    for (const options of [{}, { environment: "production" as const }]) {
      const { protocol, handler, errors } = setup(options);
      const thrown = new Error(SECRET);
      protocol.on("echo", () => Promise.reject(thrown));
      const response = await call(handler, protocol, "echo", { text: "hi" });
      await assertError(protocol, "echo", response, "internal error");
      assertEquals(errors, [thrown]);
    }
  });

  it("shows the message of a handler error in development", async () => {
    const { protocol, handler, errors } = setup(DEVELOPMENT);
    const thrown = new Error(SECRET);
    protocol.on("echo", () => Promise.reject(thrown));
    const response = await call(handler, protocol, "echo", { text: "hi" });
    await assertError(
      protocol,
      "echo",
      response,
      SECRET,
    );
    assertEquals(errors, [thrown]);
  });

  it("describes a value that is not an Error in development", async () => {
    const { protocol, handler, errors } = setup(DEVELOPMENT);
    protocol.on("echo", () => Promise.reject("plain text"));
    const response = await call(handler, protocol, "echo", { text: "hi" });
    await assertError(protocol, "echo", response, "plain text");
    assertEquals(errors.length, 1);
    assertEquals(errors[0] instanceof Error, true);
    assertEquals((errors[0] as Error).message, "plain text");
  });

  it("shows why a request is invalid in development and hides it in production", async () => {
    for (
      const [environment, expected] of [
        ["production", "invalid request for message: echo"],
        ["development", "bad request bytes"],
      ] as const
    ) {
      const { protocol, handler, errors } = setup({ environment });
      protocol.on("echo", () => "ok");
      const bodyTap = {
        readString: () => Promise.reject(new Error("bad request bytes")),
      } as unknown as ReadableTap;
      const response = await handler.handle(
        { messageName: "echo", metadata: new Map(), bodyTap },
        { signal: new AbortController().signal },
      );
      await assertError(protocol, "echo", response, expected);
      assertEquals(errors.length, 1);
      assertEquals(
        (errors[0] as Error).message,
        "invalid request for message: echo",
      );
      assertEquals(
        ((errors[0] as Error).cause as Error).message,
        "bad request bytes",
      );
    }
  });

  it("hides an error that is not the reason of an abort in production", async () => {
    const controller = new AbortController();
    const thrown = new Error("secret");
    const { protocol, handler, errors } = setup({}, (error) => {
      if (error === thrown) {
        controller.abort(new Error("request timeout"));
      }
    });
    protocol.on("echo", () => Promise.reject(thrown));
    const response = await call(
      handler,
      protocol,
      "echo",
      { text: "hi" },
      controller.signal,
    );
    await assertError(protocol, "echo", response, "internal error");
    assertEquals(controller.signal.aborted, true);
    assertEquals(errors, [thrown]);
  });

  it("shows the reason of an abort in production", async () => {
    const controller = new AbortController();
    const reason = new Error("deadline reached");
    controller.abort(reason);
    const { protocol, handler, errors } = setup();
    protocol.on("echo", () => "ok");
    const response = await call(
      handler,
      protocol,
      "echo",
      { text: "hi" },
      controller.signal,
    );
    await assertError(protocol, "echo", response, "deadline reached");
    assertEquals(errors, [reason]);
  });

  it("reports an error that the handler throws after an abort", async () => {
    const controller = new AbortController();
    const reason = new Error("request timeout");
    const late = new Error("late secret");
    const { protocol, handler, errors } = setup();
    const { started, holder } = failOnAbort(protocol, late);
    const pending = call(
      handler,
      protocol,
      "echo",
      { text: "hi" },
      controller.signal,
    );
    await started;
    controller.abort(reason);
    const response = await pending;
    await holder.handled!.catch(() => {});
    await assertError(protocol, "echo", response, "request timeout");
    assertEquals(errors.length, 2);
    assertEquals(errors.includes(reason), true);
    assertEquals(errors.includes(late), true);
  });

  it("does not report the reason of an abort twice", async () => {
    const controller = new AbortController();
    const reason = new Error("request timeout");
    const { protocol, handler, errors } = setup();
    const { started, holder } = failOnAbort(protocol, reason);
    const pending = call(
      handler,
      protocol,
      "echo",
      { text: "hi" },
      controller.signal,
    );
    await started;
    controller.abort(reason);
    const response = await pending;
    await holder.handled!.catch(() => {});
    await assertError(protocol, "echo", response, "request timeout");
    assertEquals(errors, [reason]);
  });

  it("shows a public error without a cause in both environments", async () => {
    for (const options of [{}, DEVELOPMENT]) {
      const { protocol, handler, errors } = setup(options);
      const response = await call(handler, protocol, "missing");
      await assertError(
        protocol,
        "missing",
        response,
        "unsupported message: missing",
      );
      assertEquals(
        errors.map((error) => (error as Error).message),
        ["unsupported message: missing"],
      );
    }
  });

  it("returns a public error for a message without a handler", async () => {
    const { protocol, handler, errors } = setup();
    const response = await call(handler, protocol, "count");
    await assertError(
      protocol,
      "count",
      response,
      "unsupported message: count",
    );
    assertEquals(
      errors.map((error) => (error as Error).message),
      ["unsupported message: count"],
    );
  });

  it("returns a public error when the request cannot be read", async () => {
    const { protocol, handler, errors } = setup();
    protocol.on("echo", () => "ok");
    const cause = new Error("bad request bytes");
    const bodyTap = {
      readString: () => Promise.reject(cause),
    } as unknown as ReadableTap;
    const response = await handler.handle(
      { messageName: "echo", metadata: new Map(), bodyTap },
      { signal: new AbortController().signal },
    );
    await assertError(
      protocol,
      "echo",
      response,
      "invalid request for message: echo",
    );
    assertEquals(errors.length, 1);
    assertEquals(
      (errors[0] as Error).message,
      "invalid request for message: echo",
    );
    assertEquals((errors[0] as Error).cause, cause);
  });

  it("reports a declared error of a one-way call to the server", async () => {
    const { protocol, handler, errors } = setup();
    const error = new RpcError("string", "sold out");
    protocol.on("notify", () => {
      throw error;
    });
    const response = await call(
      handler,
      protocol,
      "notify",
      {},
      undefined,
      { isOneWay: true },
    );
    await assertError(protocol, "notify", response, "sold out");
    assertEquals(errors, [error]);
  });

  it("reports a declared error that is the reason of an abort", async () => {
    const controller = new AbortController();
    const error = new RpcError("string", "sold out");
    const { protocol, handler, errors } = setup();
    const { started, holder } = failOnAbort(protocol, error);
    const pending = call(
      handler,
      protocol,
      "echo",
      { text: "hi" },
      controller.signal,
    );
    await started;
    controller.abort(error);
    const response = await pending;
    await holder.handled!.catch(() => {});
    await assertError(protocol, "echo", response, "sold out");
    assertEquals(errors, [error]);
  });

  it("returns a fixed error and drops response metadata when the response does not fit", async () => {
    const { protocol, handler, errors } = setup();
    protocol.on("count", (_request, _listener, context) => {
      context.responseMetadata.set(
        "trace",
        new TextEncoder().encode("abc"),
      );
      return "not an int";
    });
    const metadata = new Map([["id", new Uint8Array([1, 2, 3, 4])]]);
    const response = await handler.handle(
      await envelope(protocol, "count", {}, metadata),
      { signal: new AbortController().signal },
    );
    const decoded = await assertError(
      protocol,
      "count",
      response,
      "invalid response for message: count",
    );
    assertEquals(
      decoded.metadata,
      new Map([["id", new Uint8Array([1, 2, 3, 4])]]),
    );
    assertEquals(errors.length, 1);
    assertEquals(
      (errors[0] as Error).message,
      "invalid response for message: count",
    );
    assertEquals((errors[0] as Error).cause instanceof Error, true);
  });
});
