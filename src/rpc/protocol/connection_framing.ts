import type { MessageTransportOptions } from "../definitions/protocol_definitions.ts";
import { FrameAssembler } from "./frame_assembler.ts";
import { frameNettyMessage, NettyAssembler } from "./netty_framing.ts";
import { frameMessage } from "./wire_format/framing.ts";

/** A message, and what its framing tells about it. */
export interface FramedMessage {
  /** The message without its framing. */
  payload: Uint8Array;
  /** Tells which request a response is for, if the framing has that. */
  serial?: number;
}

/** Collects messages from chunks of any size. */
export interface MessageAssembler {
  /** Whether a message has begun and is not complete. */
  readonly isPending: boolean;
  /** How many bytes the message that is not complete has, as far as is known. */
  readonly pendingSize: number;
  /** Pushes a chunk and returns complete messages. */
  push(chunk: Uint8Array): FramedMessage[];
}

/** How a connection that stays open separates its messages. */
export interface ConnectionFraming {
  /**
   * The largest serial of a request. Undefined if the framing has no serials, so
   * that requests need an `id` in their metadata.
   */
  readonly maxSerial?: number;
  /** Creates what collects the messages of a connection. */
  createAssembler(): MessageAssembler;
  /** Returns the bytes to send for a message. */
  frame(message: Uint8Array, frameSize: number, serial: number): Uint8Array;
}

/** The framing of the specification. */
const STANDARD: ConnectionFraming = {
  createAssembler() {
    const assembler = new FrameAssembler();
    return {
      get isPending() {
        return assembler.isPending;
      },
      get pendingSize() {
        return assembler.pendingSize;
      },
      push: (chunk) => assembler.push(chunk).map((payload) => ({ payload })),
    };
  },
  frame: (message, frameSize) => frameMessage(message, { frameSize }),
};

/** The framing of Java's `NettyTransceiver` and `NettyServer`, and of avsc. */
const NETTY: ConnectionFraming = {
  // avsc uses the other 16 bits for its `scope` option, and drops requests where
  // they are not zero.
  maxSerial: 0xffff,
  createAssembler: () => new NettyAssembler(),
  frame: (message, _frameSize, serial) => frameNettyMessage(message, serial),
};

/**
 * Returns the framing for a connection that stays open.
 * @param options The options of the emitter or listener.
 */
export function getConnectionFraming(
  { framing = "standard" }: MessageTransportOptions,
): ConnectionFraming {
  switch (framing) {
    case "standard":
      return STANDARD;
    case "netty":
      return NETTY;
    default:
      throw new Error(`unknown framing: ${framing}`);
  }
}

/**
 * Checks the options of an emitter or a listener with a connection for each
 * request, such as HTTP, as these only have the framing of the specification.
 * @throws Error when the options have another one.
 */
export function requireStandardFraming(options: MessageTransportOptions): void {
  if (getConnectionFraming(options) !== STANDARD) {
    throw new Error(
      `The framing "${options.framing}" needs a connection that stays open. ` +
        'A listener also needs the mode "stateful" for that.',
    );
  }
}
