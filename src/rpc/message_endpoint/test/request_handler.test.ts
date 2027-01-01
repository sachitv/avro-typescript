import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { md5FromString } from "../../../internal/crypto/md5.ts";
import { createType } from "../../../type/create_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import type {
  MessageListener,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolDefinition,
} from "../../definitions/protocol_definitions.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import { Protocol } from "../../protocol_core.ts";
import { bytesToHex, toArrayBuffer } from "../../protocol/protocol_helpers.ts";
import {
  type CallRequestEnvelope,
  decodeCallResponse,
} from "../../protocol/wire_format/messages.ts";
import { type HandleOptions, RequestHandler } from "../request_handler.ts";

const definition: ProtocolDefinition = {
  protocol: "P",
  messages: {
    echo: {
      request: [{ name: "text", type: "string" }],
      response: "string",
    },
    count: { request: [], response: "int" },
    nothing: { request: [], response: "null" },
  },
};

function setup(options: MessageTransportOptions = {}) {
  const protocol = Protocol.create(definition);
  const listener: MessageListener = { protocol };
  const errors: unknown[] = [];
  const handler = new RequestHandler(
    listener,
    options,
    Protocol.create,
    (error) => errors.push(error),
  );
  return { protocol, listener, handler, errors };
}

function errorMeta(text: string): Map<string, Uint8Array> {
  return new Map([["error", new TextEncoder().encode(text)]]);
}

function differentHash(hash: Uint8Array): Uint8Array {
  const other = hash.slice();
  other[0] ^= 1;
  return other;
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

async function decodeResponse(
  protocol: Protocol,
  messageName: string,
  response: Uint8Array,
  expectHandshake = false,
) {
  const message = protocol.getMessage(messageName);
  return await decodeCallResponse(response, {
    responseType: message?.responseType ?? createType("null"),
    errorType: message?.errorType ?? createType(["string"]),
    expectHandshake,
  });
}

describe("RequestHandler", () => {
  describe("negotiate", () => {
    it("returns BOTH when the client and server hashes match", () => {
      const { protocol, handler } = setup();
      const hash = protocol.getHashBytes();
      const result = handler.negotiate({
        clientHash: hash,
        clientProtocol: null,
        serverHash: hash,
        meta: null,
      });
      assertEquals(result, {
        response: { match: "BOTH" },
        client: undefined,
      });
    });

    it("returns CLIENT and the server protocol when only the server hash differs", () => {
      const { protocol, handler } = setup();
      const result = handler.negotiate({
        clientHash: protocol.getHashBytes(),
        clientProtocol: null,
        serverHash: differentHash(protocol.getHashBytes()),
        meta: null,
      });
      assertEquals(result, {
        response: {
          match: "CLIENT",
          serverProtocol: protocol.toString(),
          serverHash: protocol.getHashBytes(),
        },
        client: undefined,
      });
    });

    it("returns NONE with the server protocol and an error for an unknown client", () => {
      const { protocol, handler } = setup();
      const result = handler.negotiate({
        clientHash: differentHash(protocol.getHashBytes()),
        clientProtocol: null,
        serverHash: protocol.getHashBytes(),
        meta: null,
      });
      assertEquals(result, {
        response: {
          match: "NONE",
          serverProtocol: protocol.toString(),
          serverHash: protocol.getHashBytes(),
          meta: errorMeta("Error: unknown client protocol hash"),
        },
      });
    });

    it("omits the server protocol when exposeProtocol is false", () => {
      const { protocol, handler } = setup({ exposeProtocol: false });
      const result = handler.negotiate({
        clientHash: differentHash(protocol.getHashBytes()),
        clientProtocol: null,
        serverHash: protocol.getHashBytes(),
        meta: null,
      });
      assertEquals(result.response, {
        match: "NONE",
        serverProtocol: null,
        serverHash: protocol.getHashBytes(),
        meta: errorMeta("Error: unknown client protocol hash"),
      });
      assertEquals(result.client, undefined);
    });

    it("adopts the protocol of a client and returns its peer protocol", () => {
      const { protocol, handler } = setup();
      const clientProtocol = Protocol.create({
        protocol: "Client",
        messages: {},
      });
      const text = clientProtocol.toString();
      const hash = md5FromString(text);
      const result = handler.negotiate({
        clientHash: hash,
        clientProtocol: text,
        serverHash: protocol.getHashBytes(),
        meta: null,
      });
      assertEquals(result.response, { match: "BOTH" });
      assertEquals(protocol.hasListenerResolvers(bytesToHex(hash)), true);
      assertEquals(result.client?.isOneWay("echo"), false);
    });

    it("uses a remembered client protocol when the client sends none", () => {
      const { protocol, handler } = setup();
      const clientProtocol = Protocol.create({
        protocol: "Client",
        messages: {},
      });
      const hash = clientProtocol.getHashBytes();
      protocol.ensureListenerResolvers(bytesToHex(hash), clientProtocol);
      const result = handler.negotiate({
        clientHash: hash,
        clientProtocol: null,
        serverHash: protocol.getHashBytes(),
        meta: null,
      });
      assertEquals(result.response, { match: "BOTH" });
      assertEquals(result.client?.isOneWay("echo"), false);
    });

    it("hides the server protocol when the client protocol does not match its hash", () => {
      const { protocol, handler } = setup({ exposeProtocol: true });
      const text = '{"protocol":"Client","messages":{}}';
      const result = handler.negotiate({
        clientHash: md5FromString("different"),
        clientProtocol: text,
        serverHash: protocol.getHashBytes(),
        meta: null,
      });
      assertEquals(result.response, {
        match: "NONE",
        serverProtocol: null,
        serverHash: protocol.getHashBytes(),
        meta: errorMeta("Error: The protocol does not match its hash."),
      });
      assertEquals(result.client, undefined);
    });
  });

  describe("handle", () => {
    it("calls the handler with the request, listener and signal", async () => {
      const { protocol, listener, handler, errors } = setup();
      const controller = new AbortController();
      const received: unknown[] = [];
      protocol.on("echo", (request, seenListener, context) => {
        received.push(request, seenListener, context.signal);
        return "hello";
      });
      const response = await call(
        handler,
        protocol,
        "echo",
        { text: "hi" },
        controller.signal,
      );
      const decoded = await decodeResponse(protocol, "echo", response);
      assertEquals(received, [{ text: "hi" }, listener, controller.signal]);
      assertEquals(decoded, {
        handshake: undefined,
        metadata: new Map(),
        isError: false,
        payload: "hello",
      });
      assertEquals(errors, []);
    });

    it("returns null when the handler has no result", async () => {
      const { protocol, handler } = setup();
      protocol.on("nothing", () => undefined);
      const response = await call(handler, protocol, "nothing");
      const decoded = await decodeResponse(protocol, "nothing", response);
      assertEquals(decoded.isError, false);
      assertEquals(decoded.payload, null);
      assertEquals(decoded.metadata.size, 0);
    });

    it("sends the handshake that the options give", async () => {
      const { protocol, handler } = setup();
      protocol.on("echo", () => "ok");
      const response = await call(
        handler,
        protocol,
        "echo",
        { text: "hi" },
        undefined,
        { handshake: { match: "BOTH" } },
      );
      const decoded = await decodeResponse(protocol, "echo", response, true);
      assertEquals(decoded.handshake, {
        match: "BOTH",
        serverProtocol: null,
        serverHash: null,
        meta: null,
      });
      assertEquals(decoded.payload, "ok");
    });

    it("copies the request id before the handler changes the metadata", async () => {
      const { protocol, handler } = setup();
      protocol.on("echo", (_request, _listener, context) => {
        context.metadata.get("id")![0] = 9;
        context.responseMetadata.set("id", new Uint8Array([8, 8, 8, 8]));
        context.responseMetadata.set(
          "trace",
          new TextEncoder().encode("abc"),
        );
        return "ok";
      });
      const metadata = new Map([["id", new Uint8Array([1, 2, 3, 4])]]);
      const response = await handler.handle(
        await envelope(protocol, "echo", { text: "hi" }, metadata),
        { signal: new AbortController().signal },
      );
      const decoded = await decodeResponse(protocol, "echo", response);
      assertEquals(
        decoded.metadata,
        new Map<string, Uint8Array>([
          ["id", new Uint8Array([1, 2, 3, 4])],
          ["trace", new TextEncoder().encode("abc")],
        ]),
      );
    });

    it("does not send an id when the request has none", async () => {
      const { protocol, handler } = setup();
      protocol.on("echo", (_request, _listener, context) => {
        context.responseMetadata.set(
          "trace",
          new TextEncoder().encode("abc"),
        );
        return "ok";
      });
      const response = await call(
        handler,
        protocol,
        "echo",
        { text: "hi" },
      );
      const decoded = await decodeResponse(protocol, "echo", response);
      assertEquals(
        decoded.metadata,
        new Map([["trace", new TextEncoder().encode("abc")]]),
      );
    });

    it("answers a ping with null without reading its body", async () => {
      const { protocol, handler, errors } = setup();
      const bodyTap = {
        readString: () => {
          throw new Error("the ping body was read");
        },
      } as unknown as ReadableTap;
      const response = await handler.handle(
        { messageName: "", metadata: new Map(), bodyTap },
        { signal: new AbortController().signal },
      );
      const decoded = await decodeResponse(protocol, "", response);
      assertEquals(decoded.isError, false);
      assertEquals(decoded.payload, null);
      assertEquals(errors, []);
    });

    it("returns a declared error without reporting it", async () => {
      const { protocol, handler, errors } = setup();
      protocol.on("echo", () => {
        throw new RpcError("string", "sold out");
      });
      const response = await call(
        handler,
        protocol,
        "echo",
        { text: "hi" },
      );
      const decoded = await decodeResponse(protocol, "echo", response);
      assertEquals(decoded.isError, true);
      assertEquals(decoded.payload, { string: "sold out" });
      assertEquals(errors, []);
    });

    it("reads the request with the resolvers of the client", async () => {
      const { protocol, handler, errors } = setup();
      protocol.on("echo", (request) => {
        assertEquals(request, "resolved:hello");
        return "done";
      });
      const client: PeerProtocol = {
        isOneWay: () => false,
        getResolvers: (messageName) => {
          assertEquals(messageName, "echo");
          return {
            request: {
              read: async (tap: ReadableTap) =>
                `resolved:${await createType("string").read(tap)}`,
            } as never,
          };
        },
      };
      const response = await call(
        handler,
        protocol,
        "echo",
        { text: "hello" },
        undefined,
        { client },
      );
      const decoded = await decodeResponse(protocol, "echo", response);
      assertEquals(decoded.payload, "done");
      assertEquals(errors, []);
    });
  });
});
