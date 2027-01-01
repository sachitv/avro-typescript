import type {
  MessageListener,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolFactory,
  ProtocolHandlerContext,
} from "../definitions/protocol_definitions.ts";
import { errorToPayload } from "../protocol/error_payload.ts";
import { readPeerProtocol } from "../protocol/peer_protocols.ts";
import {
  bytesEqual,
  bytesToHex,
  textEncoder,
} from "../protocol/protocol_helpers.ts";
import type {
  HandshakeRequestMessage,
  HandshakeResponseInit,
} from "../protocol/wire_format/handshake.ts";
import {
  type CallRequestEnvelope,
  encodeCallResponse,
} from "../protocol/wire_format/messages.ts";
import type { MetadataMap } from "../protocol/wire_format/metadata.ts";
import type { UnionType } from "../../schemas/complex/union_type.ts";
import { createType } from "../../type/create_type.ts";
import { untilAborted } from "./abort.ts";
import { readRequestPayload } from "./helpers.ts";

const NULL_TYPE = createType("null");
/** The errors of a message that the protocol does not have. */
const UNDECLARED_ERROR = createType(["string"]) as UnionType;

/** What a listener decides in a handshake. */
export interface Negotiation {
  /** What to tell the client. */
  response: HandshakeResponseInit;
  /** The protocol of the client, if it is not the same as the listener's. */
  client?: PeerProtocol;
}

/** How to handle a request. */
export interface HandleOptions {
  /** The protocol of the client, if it is not the same as the listener's. */
  client?: PeerProtocol;
  /** Stops waiting for the handler when it is aborted. */
  signal: AbortSignal;
  /** The handshake to send with the response, if there is one. */
  handshake?: HandshakeResponseInit;
  /** Whether the client does not get a response, so that it learns of no error. */
  isOneWay?: boolean;
}

/** Answers requests with the handlers of a protocol, over any transport. */
export class RequestHandler {
  readonly #listener: MessageListener;
  readonly #exposeProtocol: boolean;
  readonly #protocolFactory: ProtocolFactory;
  readonly #onError: (error: unknown) => void;

  /**
   * Creates a handler.
   * @param listener The listener that it works for.
   * @param options The options of the listener.
   * @param protocolFactory Creates the protocols that clients send.
   * @param onError Called with errors that the client does not get the details of.
   */
  constructor(
    listener: MessageListener,
    { exposeProtocol = true }: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
    onError: (error: unknown) => void,
  ) {
    this.#listener = listener;
    this.#exposeProtocol = exposeProtocol;
    this.#protocolFactory = protocolFactory;
    this.#onError = onError;
  }

  /** Decides whether the listener can read the requests of a client. */
  negotiate(request: HandshakeRequestMessage): Negotiation {
    const { protocol } = this.#listener;
    const { clientHash, clientProtocol } = request;
    const hashKey = bytesToHex(clientHash);
    const isSame = hashKey === protocol.hashKey;
    const serverHash = protocol.getHashBytes();
    if (!isSame && !protocol.hasListenerResolvers(hashKey)) {
      let problem: unknown = new Error("unknown client protocol hash");
      let serverProtocol = this.#exposeProtocol ? protocol.toString() : null;
      if (clientProtocol !== null) {
        problem = undefined;
        try {
          protocol.ensureListenerResolvers(
            hashKey,
            readPeerProtocol(clientProtocol, clientHash, this.#protocolFactory),
          );
        } catch (err) {
          problem = err;
          serverProtocol = null;
        }
      }
      if (problem !== undefined) {
        const meta = new Map([["error", textEncoder.encode(String(problem))]]);
        return {
          response: { match: "NONE", serverProtocol, serverHash, meta },
        };
      }
    }

    const response: HandshakeResponseInit =
      bytesEqual(request.serverHash, serverHash) ? { match: "BOTH" } : {
        match: "CLIENT",
        serverProtocol: protocol.toString(),
        serverHash,
      };
    const client = isSame ? undefined : protocol.getClientProtocol(hashKey);
    return { response, client };
  }

  /**
   * Handles a request.
   * @param envelope The request.
   * @param options How to handle it.
   * @returns The response, which can be an error.
   */
  async handle(
    envelope: CallRequestEnvelope,
    { client, signal, handshake, isOneWay = false }: HandleOptions,
  ): Promise<Uint8Array> {
    const { messageName } = envelope;
    // A message without a name is a ping, which has an empty response. Its
    // parameters are ignored.
    const isPing = messageName === "";
    const message = this.#listener.protocol.getMessage(messageName);
    const errorType = message?.errorType ?? UNDECLARED_ERROR;
    const responseMetadata: MetadataMap = new Map();
    // A copy, as the handler gets the same map.
    const id = envelope.metadata.get("id")?.slice();
    const encode = (isError: boolean, payload: unknown) => {
      return encodeCallResponse({
        handshake,
        metadata: id
          ? new Map([...responseMetadata, ["id", id]])
          : responseMetadata,
        isError,
        payload,
        responseType: message?.responseType ?? NULL_TYPE,
        errorType,
      });
    };

    /** Reports a response that cannot be sent, and what to send instead. */
    const reject = (cause: unknown) => {
      // The details are for the server, as they can contain any data.
      const text = `invalid response for message: ${messageName}`;
      this.#onError(new Error(text, { cause }));
      // It can be what is not valid.
      responseMetadata.clear();
      return encode(true, errorToPayload(new Error(text), errorType));
    };

    let result: unknown;
    try {
      result = isPing ? null : await this.#callHandler(envelope, client, {
        metadata: envelope.metadata,
        responseMetadata,
        signal,
      });
    } catch (err) {
      if (signal.aborted || isOneWay) {
        this.#onError(err);
      }
      return await encode(true, errorToPayload(err, errorType)).catch(reject);
    }
    // A handler without a result returns undefined.
    return await encode(false, result ?? null).catch(reject);
  }

  async #callHandler(
    envelope: CallRequestEnvelope,
    client: PeerProtocol | undefined,
    context: ProtocolHandlerContext,
  ): Promise<unknown> {
    const { protocol } = this.#listener;
    const { messageName } = envelope;
    const message = protocol.getMessage(messageName);
    const handler = protocol.getHandler(messageName);
    if (!message || !handler) {
      throw new Error(`unsupported message: ${messageName}`);
    }
    const request = await readRequestPayload(
      envelope,
      message,
      client?.getResolvers(messageName),
    );
    return await untilAborted(
      (async () => await handler(request, this.#listener, context))(),
      context.signal,
    );
  }
}
