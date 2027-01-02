import type { ConnectionFraming } from "../protocol/connection_framing.ts";
import { FrameAssembler } from "../protocol/frame_assembler.ts";
import { MessageReader } from "../protocol/message_reader.ts";
import type {
  BinaryDuplex,
  BinaryReadable,
} from "../protocol/transports/transport_helpers.ts";
import type {
  CallRequestEnvelope,
  CallRequestInit,
  CallResponseEnvelope,
} from "../protocol/wire_format/messages.ts";
import { payloadToError } from "../protocol/error_payload.ts";
import { abandon, untilAborted } from "./abort.ts";
import type { Message } from "../definitions/message_definition.ts";
import type { ResolverEntry } from "../definitions/protocol_definitions.ts";
import { createType } from "../../type/create_type.ts";

/** What a request asks for. */
export type RequestContent = Pick<
  CallRequestInit<unknown>,
  "messageName" | "request" | "requestType"
>;

/**
 * A request without a message. The specification calls it a ping, and only its
 * handshake matters.
 */
export const PING: RequestContent = {
  messageName: "",
  request: null,
  requestType: createType("null"),
};

/**
 * Reads a single framed message from a binary readable stream in the context of message endpoints.
 * Uses a FrameAssembler to accumulate chunks until a complete message is formed.
 * @param readable The binary readable stream to read from.
 * @returns A promise that resolves to the Uint8Array of the framed message.
 * @throws Error if no framed message is received.
 */
export async function readSingleMessage(
  readable: BinaryReadable,
): Promise<Uint8Array> {
  const assembler = new FrameAssembler();
  while (true) {
    const chunk = await readable.read();
    if (chunk === null) {
      break;
    }
    const messages = assembler.push(chunk);
    if (messages.length) {
      return messages[0];
    }
  }
  throw new Error("no framed message received");
}

/**
 * Sends a request over a transport of its own, and reads the response.
 *
 * It does not wait until the transport is closed after that. If it fails, the
 * transport is still open.
 * @param duplex The transport.
 * @param request The framed request.
 * @returns The response.
 */
export async function exchangeMessage(
  { readable, writable }: BinaryDuplex,
  request: Uint8Array,
): Promise<Uint8Array> {
  await writable.write(request);
  await writable.close();
  const response = await readSingleMessage(readable);
  // The server does not have to close the connection.
  abandon({ readable, writable: {} }, undefined);
  return response;
}

/**
 * Opens a transport and makes one exchange over it. If that fails or is stopped,
 * the transport is ended, also when it only opens after that.
 * @param open Opens the transport.
 * @param exchange Sends the request and reads the response.
 * @param signal Stops the exchange.
 * @returns The response.
 */
export async function exchangeOverNewTransport(
  open: () => Promise<BinaryDuplex>,
  exchange: (duplex: BinaryDuplex) => Promise<Uint8Array>,
  signal: AbortSignal,
): Promise<Uint8Array> {
  const opening = open();
  const run = async () => {
    const duplex = await opening;
    signal.throwIfAborted();
    return await exchange(duplex);
  };
  try {
    return await untilAborted(run(), signal);
  } catch (error) {
    // The transport can still be opening, so nothing waits for this.
    opening.then((duplex) => abandon(duplex, error), () => {});
    throw error;
  }
}

/** The protocol in a handshake can have 1 MiB characters, of up to 4 bytes. */
const MAX_HANDSHAKE_SIZE = 5 * 1024 * 1024;

/**
 * Sends one request over a connection that stays open, reads the response, and
 * closes the connection.
 *
 * If it fails, the connection is still open.
 * @param duplex The connection.
 * @param request The request, which only has a handshake.
 * @param framing The framing of the connection, which has serials.
 * @returns The response.
 */
export async function exchangeOverConnection(
  { readable, writable }: BinaryDuplex,
  request: Uint8Array,
  framing: ConnectionFraming,
): Promise<Uint8Array> {
  const reader = new MessageReader(readable, {
    framing,
    maxSize: MAX_HANDSHAKE_SIZE,
  });
  // avsc only accepts serials of 16 bits.
  const serial = 1;
  await writable.write(framing.frame(request, Infinity, serial));
  // Not before the response, as closing one direction can close both.
  const response = await reader.next();
  if (!response) {
    throw new Error("no framed message received");
  }
  if (response.serial !== serial) {
    throw new Error(
      `The server responded to request ${response.serial}, which was not sent.`,
    );
  }
  abandon({ readable, writable: { abort: () => writable.close() } }, undefined);
  return response.payload;
}

/**
 * Reads the payload from a call response envelope in the context of message endpoints.
 * Uses a resolver for schema resolution if provided.
 * @param envelope The call response envelope containing the body tap.
 * @param message The message definition for type information.
 * @param resolver Optional resolver entry for custom schema resolution.
 * @returns A promise that resolves to the deserialized response payload.
 * @throws RpcError when the response is an error.
 */
export async function readResponsePayload(
  envelope: CallResponseEnvelope,
  message: Message,
  resolver?: ResolverEntry,
): Promise<unknown> {
  const tap = envelope.bodyTap;
  if (envelope.isError) {
    throw payloadToError(
      await (resolver?.error ?? message.errorType).read(tap),
    );
  }
  if (resolver?.response) {
    return await resolver.response.read(tap);
  }
  return await message.responseType.read(tap);
}

/**
 * Reads the payload from a call request envelope in the context of message endpoints.
 * Uses a resolver for schema resolution if provided, otherwise falls back to message types.
 * @param envelope The call request envelope containing the body tap.
 * @param message The message definition for type information.
 * @param resolver Optional resolver entry for custom schema resolution.
 * @returns A promise that resolves to the deserialized request payload.
 */
export async function readRequestPayload(
  envelope: CallRequestEnvelope,
  message: Message,
  resolver?: ResolverEntry,
): Promise<unknown> {
  if (resolver?.request) {
    return await resolver.request.read(envelope.bodyTap);
  }
  return await message.requestType.read(envelope.bodyTap);
}
