import { encodeCallRequest } from "./protocol/wire_format/messages.ts";
import { frameMessage } from "./protocol/wire_format/framing.ts";
import {
  type HandshakeRequestInit,
  readHandshakeResponseFromTap,
} from "./protocol/wire_format/handshake.ts";
import { ReadableTap } from "../serialization/tap.ts";
import { metadataWithId, toArrayBuffer } from "./protocol/protocol_helpers.ts";
import {
  exchangeMessage,
  exchangeOverConnection,
  exchangeOverNewTransport,
} from "./message_endpoint/helpers.ts";
import { PendingCalls } from "./message_endpoint/pending_calls.ts";
import { getConnectionFraming } from "./protocol/connection_framing.ts";
import { toBinaryDuplex } from "./protocol/transports/transport_helpers.ts";
import type {
  BinaryDuplex,
  BinaryDuplexLike,
} from "./protocol/transports/transport_helpers.ts";
import type { MessageTransportOptions } from "./definitions/protocol_definitions.ts";
import { Protocol } from "./protocol_core.ts";
import { createType } from "../type/create_type.ts";

/**
 * Discovers the protocol from a remote server by sending a handshake request.
 *
 * @param transportFactory Factory function that returns a Promise resolving to a BinaryDuplexLike transport.
 * @param opts Optional message transport options. Use `framing: "netty"` for
 * avsc, or Java with Netty, on a connection such as TCP. `requestTimeout` limits
 * the time for all of it, and there is no limit by default.
 * @returns A Promise that resolves to the discovered Protocol.
 * @throws Error if the server does not provide a protocol in the handshake response.
 */
export async function discoverProtocol(
  transportFactory: () => Promise<BinaryDuplexLike>,
  opts: MessageTransportOptions = {},
): Promise<Protocol> {
  const framing = getConnectionFraming(opts);
  const isConnection = framing.maxSerial !== undefined;
  const open = async () => {
    const duplex = toBinaryDuplex(await transportFactory());
    return isConnection ? withAbort(duplex) : duplex;
  };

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
  const payload = await new PendingCalls(opts.requestTimeout ?? Infinity).run(
    undefined,
    (signal) =>
      exchangeOverNewTransport(
        open,
        (duplex) =>
          isConnection
            ? exchangeOverConnection(duplex, encoded, framing)
            : exchangeMessage(
              duplex,
              frameMessage(encoded, { frameSize: opts.frameSize }),
            ),
        signal,
      ),
  );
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

/** Makes a connection close when it is aborted, if it cannot be otherwise. */
function withAbort({ readable, writable }: BinaryDuplex): BinaryDuplex {
  return {
    readable,
    writable: {
      write: (data) => writable.write(data),
      close: () => writable.close(),
      abort: (reason) =>
        writable.abort ? writable.abort(reason) : writable.close(),
    },
  };
}
