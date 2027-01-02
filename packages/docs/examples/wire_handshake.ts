import {
  decodeHandshakeRequest,
  decodeHandshakeResponse,
  encodeHandshakeRequest,
  encodeHandshakeResponse,
  Protocol,
} from "@sachitv/avro-typescript";

const protocol = Protocol.create({ protocol: "Ping" });

// Client
const request = await encodeHandshakeRequest({
  clientHash: protocol.getHashBytes(),
  clientProtocol: null,
  serverHash: protocol.getHashBytes(),
  meta: new Map([["trace-id", new Uint8Array([1])]]),
});

// Server
const { serverHash, meta } = await decodeHandshakeRequest(request);
console.log(serverHash.length, meta?.get("trace-id"));
const response = await encodeHandshakeResponse({ match: "BOTH" });

// Client
const { match } = await decodeHandshakeResponse(response);
console.log(match);
