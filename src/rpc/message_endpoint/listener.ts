import { encodeCallResponse } from "../protocol/wire_format/messages.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import {
  encodeHandshakeResponse,
  type HandshakeRequestMessage,
  type HandshakeResponseInit,
} from "../protocol/wire_format/handshake.ts";
import { readPeerProtocol } from "../protocol/peer_protocols.ts";
import {
  bytesEqual,
  bytesToHex,
  textEncoder,
  toArrayBuffer,
} from "../protocol/protocol_helpers.ts";
import { errorToPayload } from "../protocol/error_payload.ts";
import type { CallRequestEnvelope } from "../protocol/wire_format/messages.ts";
import type { UnionType } from "../../schemas/complex/union_type.ts";
import { createType } from "../../type/create_type.ts";
import type {
  BinaryDuplexLike,
  BinaryWritable,
} from "../protocol/transports/transport_helpers.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { MessageEndpoint } from "./base.ts";
import { decodeCallRequestEnvelope } from "../protocol/wire_format/messages.ts";
import { readRequestPayload } from "./helpers.ts";
import type {
  CallRequestEnvelopeDecoder,
  MessageTransportOptions,
  ProtocolFactory,
  ProtocolLike,
} from "../definitions/protocol_definitions.ts";
import { FrameAssembler } from "../protocol/frame_assembler.ts";
import type { Message } from "../definitions/message_definition.ts";

/** The errors of a message that the protocol does not have. */
const UNDECLARED_ERROR = createType(["string"]) as UnionType;

/**
 * Abstract base class for message listeners.
 * Listens for incoming RPC requests and dispatches them to handlers.
 */
export abstract class MessageListener extends MessageEndpoint {
  /**
   * Destroys the listener, stopping it from accepting new requests.
   * @param noWait If true, does not wait for pending requests to complete (if applicable).
   */
  abstract destroy(noWait?: boolean): void;

  /**
   * Waits until the listener is done with its transport.
   */
  abstract waitForClose(): Promise<void>;
}

/**
 * Stateless implementation of MessageListener.
 * Handles one request per connection, common in HTTP-based transports.
 */
export class StatelessListener extends MessageListener {
  #transport: BinaryDuplexLike;
  #destroyed = false;
  #protocolFactory: ProtocolFactory;
  #requestDecoder: CallRequestEnvelopeDecoder;
  #runPromise: Promise<void>;
  #exposeProtocol: boolean;
  #maxRequestSize: number;
  #requestTimeout: number;

  /**
   * Creates a new StatelessListener.
   * @param protocol The protocol definition.
   * @param transport The binary transport to read from/write to.
   * @param opts Configuration options.
   * @param protocolFactory Factory for creating protocol instances from schema.
   */
  constructor(
    protocol: ProtocolLike,
    transport: BinaryDuplexLike,
    opts: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
  ) {
    super(protocol, opts);
    this.#transport = transport;
    this.#protocolFactory = protocolFactory;
    this.#requestDecoder = opts.requestDecoder ?? decodeCallRequestEnvelope;
    this.#exposeProtocol = opts.exposeProtocol ?? true;
    // Security: limit request size to prevent DoS (default 10MB)
    this.#maxRequestSize = opts.maxRequestSize ?? 10 * 1024 * 1024;
    // Security: timeout to prevent hanging requests (default 30 seconds)
    this.#requestTimeout = opts.requestTimeout ?? 30_000;
    this.#runPromise = this.#run();
  }

  /**
   * Destroys the listener.
   */
  destroy(): void {
    if (!this.#destroyed) {
      this.#destroyed = true;
      this.dispatchEot(0);
    }
  }

  /**
   * Waits for the listener's main loop to exit.
   */
  override waitForClose(): Promise<void> {
    return this.#runPromise;
  }

  async #run(): Promise<void> {
    const duplex = toBinaryDuplex(this.#transport);
    const assembler = new FrameAssembler();
    let totalSize = 0;

    try {
      // Set up timeout for the entire request processing
      const timeoutController = new AbortController();
      const timeoutId = setTimeout(() => {
        timeoutController.abort();
      }, this.#requestTimeout);

      try {
        while (!timeoutController.signal.aborted) {
          const chunk = await duplex.readable.read();
          if (chunk === null) {
            break;
          }

          // Security: check size limit to prevent DoS
          totalSize += chunk.length;
          if (totalSize > this.#maxRequestSize) {
            throw new Error(
              `request too large: ${totalSize} bytes (max: ${this.#maxRequestSize})`,
            );
          }

          const messages = assembler.push(chunk);
          if (messages.length > 0) {
            // Process the first complete message
            await this.#handleRequest(messages[0], duplex);
            return; // Only process one request per connection in stateless mode
          }
        }

        if (timeoutController.signal.aborted) {
          throw new Error("request timeout");
        }

        throw new Error("no request payload");
      } finally {
        clearTimeout(timeoutId);
      }
    } catch (err) {
      this.dispatchError(err);
    } finally {
      await duplex.writable.close();
      this.destroy();
    }
  }

  async #handleRequest(
    payload: Uint8Array,
    duplex: { writable: BinaryWritable },
  ): Promise<void> {
    const envelope = await this.#requestDecoder(
      toArrayBuffer(payload),
      { expectHandshake: true },
    );
    if (!envelope.handshake) {
      throw new Error("missing handshake request");
    }
    const handshake = this.#negotiate(envelope.handshake);
    this.dispatchHandshake(envelope.handshake, handshake);
    if (handshake.match === "NONE") {
      // The client has to send the request again, so it must not be handled.
      await this.#respond(await encodeHandshakeResponse(handshake), duplex);
      return;
    }
    if (envelope.messageName === "") {
      // A ping, which has an empty response. Its parameters are ignored.
      const response = await encodeCallResponse({
        handshake,
        metadata: envelope.metadata,
        isError: false,
        payload: null,
        responseType: createType("null"),
        errorType: UNDECLARED_ERROR,
      });
      await this.#respond(response, duplex);
      return;
    }

    const message = this.protocol.getMessage(envelope.messageName);
    const errorType = message?.errorType ?? UNDECLARED_ERROR;
    const encode = (isError: boolean, payload: unknown) =>
      encodeCallResponse({
        handshake,
        metadata: envelope.metadata,
        isError,
        payload,
        responseType: message?.responseType ?? createType("null"),
        errorType,
      });

    let response: Uint8Array;
    try {
      const result = await this.#callHandler(envelope, message);
      try {
        // A handler without a result returns undefined.
        response = await encode(false, result ?? null);
      } catch (cause) {
        // The details are for the server, as they can contain any data.
        const text = `invalid response for message: ${envelope.messageName}`;
        this.dispatchError(new Error(text, { cause }));
        throw new Error(text);
      }
    } catch (err) {
      response = await encode(true, errorToPayload(err, errorType));
    }
    await this.#respond(response, duplex);
  }

  async #callHandler(
    envelope: CallRequestEnvelope,
    message: Message | undefined,
  ): Promise<unknown> {
    const handler = message && this.protocol.getHandler(message.name);
    if (!handler) {
      throw new Error(`unsupported message: ${envelope.messageName}`);
    }
    // Nothing is awaited since the handshake, so the client's protocol cannot
    // have been forgotten.
    const resolver = this.protocol.getListenerResolvers(
      bytesToHex(envelope.handshake!.clientHash),
      message.name,
    );
    const request = await readRequestPayload(envelope, message, resolver);
    return await handler(request, this, { metadata: envelope.metadata });
  }

  async #respond(
    payload: Uint8Array,
    { writable }: { writable: BinaryWritable },
  ): Promise<void> {
    await writable.write(frameMessage(payload, { frameSize: this.frameSize }));
  }

  /** Decides whether the listener can read the client's request. */
  #negotiate(request: HandshakeRequestMessage): HandshakeResponseInit {
    const { clientHash, clientProtocol } = request;
    const hashKey = bytesToHex(clientHash);
    let problem: unknown;
    let invalid = false;
    if (
      hashKey !== this.protocol.hashKey &&
      !this.protocol.hasListenerResolvers(hashKey)
    ) {
      if (clientProtocol === null) {
        problem = new Error("unknown client protocol hash");
      } else {
        try {
          this.protocol.ensureListenerResolvers(
            hashKey,
            readPeerProtocol(clientProtocol, clientHash, this.#protocolFactory),
          );
        } catch (err) {
          problem = err;
          invalid = true;
        }
      }
    }

    const serverHash = this.protocol.getHashBytes();
    if (!problem && bytesEqual(request.serverHash, serverHash)) {
      return { match: "BOTH" };
    }
    const serverProtocol = this.protocol.toString();
    if (!problem) {
      return { match: "CLIENT", serverProtocol, serverHash };
    }
    return {
      match: "NONE",
      serverProtocol: this.#exposeProtocol && !invalid ? serverProtocol : null,
      serverHash,
      meta: new Map([["error", textEncoder.encode(String(problem))]]),
    };
  }
}
