import { encodeCallRequest } from "./protocol/wire_format/messages.ts";
import { frameMessage } from "./protocol/wire_format/framing.ts";
import {
  type HandshakeRequestInit,
  readHandshakeResponseFromTap,
} from "./protocol/wire_format/handshake.ts";
import { ReadableTap } from "../serialization/tap.ts";
import { metadataWithId, toArrayBuffer } from "./protocol/protocol_helpers.ts";
import { abandon } from "./message_endpoint/abort.ts";
import { exchangeMessage } from "./message_endpoint/helpers.ts";
import { toBinaryDuplex } from "./protocol/transports/transport_helpers.ts";
import type { BinaryDuplexLike } from "./protocol/transports/transport_helpers.ts";
import type { MessageTransportOptions } from "./definitions/protocol_definitions.ts";
import { Protocol } from "./protocol_core.ts";
import { createType } from "../type/create_type.ts";

/**
 * Discovers the protocol from a remote server by sending a handshake request.
 *
 * @param transportFactory Factory function that returns a Promise resolving to a BinaryDuplexLike transport.
 * @param opts Optional message transport options.
 * @returns A Promise that resolves to the discovered Protocol.
 * @throws Error if the server does not provide a protocol in the handshake response.
 */
export async function discoverProtocol(
  transportFactory: () => Promise<BinaryDuplexLike>,
  opts: MessageTransportOptions = {},
): Promise<Protocol> {
  const transport = toBinaryDuplex(await transportFactory());

  // Use a dummy hash to force a mismatch
  const dummyHash = new Uint8Array(16);
  const handshake: HandshakeRequestInit = {
    clientHash: dummyHash,
    clientProtocol: null,
    serverHash: dummyHash,
  };

  // Send a dummy request
  const metadata = metadataWithId(0);
  const encoded = await encodeCallRequest({
    handshake,
    metadata,
    messageName: "",
    request: null,
    requestType: createType("null"),
  });
  const framed = frameMessage(encoded, { frameSize: opts.frameSize });
  let payload: Uint8Array;
  try {
    payload = await exchangeMessage(transport, framed);
  } catch (error) {
    abandon(transport, error);
    throw error;
  }
  // A server that does not know the client only responds with a handshake.
  const { serverProtocol } = await readHandshakeResponseFromTap(
    new ReadableTap(toArrayBuffer(payload)),
  );

  if (serverProtocol) {
    // Security: validate JSON before parsing
    if (serverProtocol.length > 1024 * 1024) { // 1MB limit
      throw new Error("invalid server protocol: too large");
    }
    try {
      const protocolData = JSON.parse(serverProtocol);
      return Protocol.create(protocolData);
    } catch (err) {
      const errorMessage = err instanceof Error ? err.message : "unknown error";
      throw new Error(`invalid server protocol JSON: ${errorMessage}`);
    }
  }

  throw new Error("Server did not provide protocol in handshake response");
}
