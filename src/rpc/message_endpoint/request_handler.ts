import type {
  MessageListener,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolFactory,
  ProtocolHandlerContext,
} from "../definitions/protocol_definitions.ts";
import {
  describeError,
  toDeclaredError,
  toError,
} from "../protocol/error_payload.ts";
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

/** An error with a message that clients can always get. Its cause is not. */
class PublicError extends Error {}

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
  /** Whether to make a negative id of a request positive, as avro-js expects. */
  negateId?: boolean;
}

/** Answers requests with the handlers of a protocol, over any transport. */
export class RequestHandler {
  readonly #listener: MessageListener;
  readonly #exposeProtocol: boolean;
  readonly #isDevelopment: boolean;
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
    { environment, exposeProtocol = true }: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
    onError: (error: unknown) => void,
  ) {
    this.#listener = listener;
    this.#exposeProtocol = exposeProtocol;
    this.#isDevelopment = environment === "development";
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
          response: {
            match: "NONE",
            serverProtocol,
            // avsc takes a hash as a sign that the protocol is there too.
            serverHash: serverProtocol === null ? null : serverHash,
            meta,
          },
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
    { client, signal, handshake, isOneWay = false, negateId = false }:
      HandleOptions,
  ): Promise<Uint8Array> {
    const { messageName } = envelope;
    // A message without a name is a ping, which has an empty response. Its
    // parameters are ignored.
    const isPing = messageName === "";
    const message = this.#listener.protocol.getMessage(messageName);
    const errorType = message?.errorType ?? UNDECLARED_ERROR;
    const responseMetadata: MetadataMap = new Map();
    const sentId = envelope.metadata.get("id");
    // A copy, as the handler gets the same map. Not with slice(), which makes no
    // copy of a Buffer, and a decoder can return one.
    const id = sentId && new Uint8Array(sentId);
    if (negateId && id?.length === 4) {
      const view = new DataView(id.buffer);
      view.setInt32(0, Math.abs(view.getInt32(0)));
    }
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

    /** Responds with an error that the message does not declare. */
    const fail = (thrown: unknown) => {
      // Anything can be thrown, also what fails when it is looked at.
      const error = toError(thrown);
      this.#onError(error);
      return encode(true, { string: this.#describe(error, signal) });
    };

    /** Responds that the response cannot be sent. */
    const reject = (cause: unknown) => {
      // It can be what is not valid.
      responseMetadata.clear();
      const text = `invalid response for message: ${messageName}`;
      return fail(new PublicError(text, { cause }));
    };

    let result: unknown;
    try {
      result = isPing ? null : await this.#callHandler(envelope, client, {
        metadata: envelope.metadata,
        responseMetadata,
        signal,
      });
    } catch (err) {
      const declared = toDeclaredError(err, errorType);
      if (declared === undefined) {
        return await fail(err).catch(reject);
      }
      if (signal.aborted || isOneWay) {
        this.#onError(err);
      }
      return await encode(true, declared).catch(reject);
    }
    // A handler without a result returns undefined.
    return await encode(false, result ?? null).catch(reject);
  }

  /** Returns what a client gets to know about an error. */
  #describe(error: Error, signal: AbortSignal): string {
    const isPublic = error instanceof PublicError;
    if (this.#isDevelopment) {
      return describeError((isPublic && error.cause) || error);
    }
    // The listener aborts requests itself, so that reason has no secrets.
    return isPublic || (signal.aborted && error === signal.reason)
      ? describeError(error)
      : "internal error";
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
      throw new PublicError(`unsupported message: ${messageName}`);
    }
    let request: unknown;
    try {
      const resolvers = client?.getResolvers(messageName);
      request = await readRequestPayload(envelope, message, resolvers);
    } catch (cause) {
      const text = `invalid request for message: ${messageName}`;
      throw new PublicError(text, { cause });
    }
    const { signal } = context;
    const result = (async () => {
      try {
        return await handler(request, this.#listener, context);
      } catch (error) {
        // Nobody waits for it any more, so it would be lost.
        if (signal.aborted && error !== signal.reason) {
          this.#onError(error);
        }
        throw error;
      }
    })();
    return await untilAborted(result, signal);
  }
}
