import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  createType,
  decodeCallRequest,
  decodeCallRequestEnvelope,
  decodeCallResponse,
  decodeCallResponseEnvelope,
  decodeFramedMessage,
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  encodeCallRequest,
  encodeCallResponse,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  frameMessage,
} from "../mod.ts";

const INT = createType("int");
const ERRORS = createType(["string"]);
const HASH = new Uint8Array(16).fill(3);

/** The same bytes in all forms that decoders take. */
function forms(bytes: Uint8Array): (ArrayBuffer | Uint8Array)[] {
  const larger = new Uint8Array(bytes.length + 6).fill(9);
  larger.set(bytes, 2);
  const shared = new Uint8Array(new SharedArrayBuffer(larger.length));
  shared.set(larger);
  return [
    bytes,
    bytes.slice().buffer,
    // Only a part of its buffer.
    larger.subarray(2, 2 + bytes.length),
    shared.subarray(2, 2 + bytes.length),
  ];
}

describe("Exported functions for the RPC wire format", () => {
  it("encode and decode handshakes", async () => {
    const request = await encodeHandshakeRequest({
      clientHash: HASH,
      clientProtocol: "text",
      serverHash: HASH,
    });
    for (const data of forms(request)) {
      const { clientHash, clientProtocol } = await decodeHandshakeRequest(data);
      assertEquals([clientHash, clientProtocol], [HASH, "text"]);
    }
    const response = await encodeHandshakeResponse({
      match: "CLIENT",
      serverHash: HASH,
    });
    for (const data of forms(response)) {
      const { match, serverHash } = await decodeHandshakeResponse(data);
      assertEquals([match, serverHash], ["CLIENT", HASH]);
    }
  });

  it("encode and decode requests", async () => {
    const encoded = await encodeCallRequest({
      messageName: "twice",
      request: 21,
      requestType: INT,
    });
    for (const data of forms(encoded)) {
      for (const expectHandshake of [false, undefined]) {
        const options = { expectHandshake };
        const { messageName, request } = await decodeCallRequest(data, {
          requestType: INT,
          ...options,
        });
        assertEquals([messageName, request], ["twice", 21]);
        const envelope = await decodeCallRequestEnvelope(data, options);
        assertEquals(await INT.read(envelope.bodyTap), 21);
      }
    }
  });

  it("encode and decode responses", async () => {
    const encoded = await encodeCallResponse({
      isError: false,
      payload: 42,
      responseType: INT,
      errorType: ERRORS,
    });
    for (const data of forms(encoded)) {
      const { payload } = await decodeCallResponse(data, {
        responseType: INT,
        errorType: ERRORS,
        expectHandshake: false,
      });
      assertEquals(payload, 42);
      const envelope = await decodeCallResponseEnvelope(data, {
        expectHandshake: false,
      });
      assertEquals(await INT.read(envelope.bodyTap), 42);
    }
  });

  it("frame messages", () => {
    const message = Uint8Array.of(1, 2, 3, 4, 5);
    const framed = frameMessage(message, { frameSize: 2 });
    for (const data of forms(framed)) {
      const { payload, nextOffset } = decodeFramedMessage(data);
      assertEquals(payload, message);
      assertEquals(nextOffset, framed.length);
    }
  });
});
