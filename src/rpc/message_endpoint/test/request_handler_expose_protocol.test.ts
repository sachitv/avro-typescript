import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { md5FromString } from "../../../internal/crypto/md5.ts";
import { Protocol } from "../../protocol_core.ts";
import { bytesToHex, textEncoder } from "../../protocol/protocol_helpers.ts";
import type { HandshakeRequestMessage } from "../../protocol/wire_format/handshake.ts";
import { RequestHandler } from "../request_handler.ts";

const UNKNOWN_HASH = new Uint8Array(16).fill(1);
const UNKNOWN_SERVER_HASH = new Uint8Array(16).fill(2);

const createServer = () =>
  Protocol.create({
    protocol: "Server",
    messages: { get: { request: [], response: "int" } },
  });

const createClientProtocol = () =>
  Protocol.create({
    protocol: "Client",
    messages: { get: { request: [], response: "int" } },
  });

function negotiate(
  server: Protocol,
  exposeProtocol: boolean | undefined,
  request: Omit<HandshakeRequestMessage, "meta">,
) {
  const handler = new RequestHandler(
    { protocol: server },
    { exposeProtocol },
    Protocol.create,
    (error) => {
      throw error;
    },
  );
  return handler.negotiate({ ...request, meta: null });
}

describe("RequestHandler.negotiate", () => {
  for (const exposeProtocol of [undefined, true, false] as const) {
    it(`matches a known client with exposeProtocol ${exposeProtocol}`, () => {
      const server = createServer();
      const result = negotiate(server, exposeProtocol, {
        clientHash: server.getHashBytes(),
        clientProtocol: null,
        serverHash: server.getHashBytes(),
      });
      assertEquals(result.response, { match: "BOTH" });
      assertEquals(result.client, undefined);
    });

    it(`hides the protocol from an unknown client with exposeProtocol ${exposeProtocol}`, () => {
      const server = createServer();
      const { response } = negotiate(server, exposeProtocol, {
        clientHash: UNKNOWN_HASH,
        clientProtocol: null,
        serverHash: UNKNOWN_SERVER_HASH,
      });
      const isExposed = exposeProtocol !== false;
      assertEquals(response, {
        match: "NONE",
        serverProtocol: isExposed ? server.toString() : null,
        serverHash: isExposed ? server.getHashBytes() : null,
        meta: new Map([
          ["error", textEncoder.encode("Error: unknown client protocol hash")],
        ]),
      });
    });

    it(`hides the protocol from a refused client with exposeProtocol ${exposeProtocol}`, () => {
      const server = createServer();
      const { response } = negotiate(server, exposeProtocol, {
        clientHash: UNKNOWN_HASH,
        clientProtocol: createClientProtocol().toString(),
        serverHash: UNKNOWN_SERVER_HASH,
      });
      assertEquals(response, {
        match: "NONE",
        serverProtocol: null,
        serverHash: null,
        meta: new Map([
          [
            "error",
            textEncoder.encode("Error: The protocol does not match its hash."),
          ],
        ]),
      });
    });
  }

  it("accepts an unknown client that sends its matching protocol", () => {
    const server = createServer();
    const clientProtocol = createClientProtocol().toString();
    const clientHash = md5FromString(clientProtocol);
    const result = negotiate(server, false, {
      clientHash,
      clientProtocol,
      serverHash: UNKNOWN_SERVER_HASH,
    });
    assertEquals(result.response, {
      match: "CLIENT",
      serverProtocol: server.toString(),
      serverHash: server.getHashBytes(),
    });
    assertEquals(result.client !== undefined, true);
    assertEquals(server.hasListenerResolvers(bytesToHex(clientHash)), true);
  });
});
