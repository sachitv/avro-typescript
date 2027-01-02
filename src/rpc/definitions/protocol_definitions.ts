import type { CreateTypeOptions, SchemaLike } from "../../type/create_type.ts";
import type {
  MetadataInit,
  MetadataMap,
} from "../protocol/wire_format/metadata.ts";
import type { CallRequestEnvelope } from "../protocol/wire_format/messages.ts";
import type { Resolver } from "../../schemas/resolver.ts";
import type { NamedType } from "../../schemas/complex/named_type.ts";
import type { Message } from "./message_definition.ts";

/**
 * Represents the definition of an Avro protocol, which includes the protocol name, optional namespace,
 * optional custom types, and a map of message definitions.
 */
export interface ProtocolDefinition {
  /** The name of the protocol. */
  protocol: string;
  /** Optional namespace for the protocol. */
  namespace?: string;
  /** Optional array of custom schema types defined in the protocol. */
  types?: SchemaLike[];
  /** Optional record of message names to their definitions. */
  messages?: Record<string, MessageDefinition>;
}

/**
 * Defines a message within an Avro protocol, specifying the request parameters, response type,
 * possible errors, and whether it's one-way.
 */
export interface MessageDefinition {
  /** Optional documentation for the message. */
  doc?: string;
  /** Array of schemas for the request parameters. */
  request: SchemaLike[];
  /** Schema for the response. */
  response: SchemaLike;
  /** Optional array of schemas for possible error types. */
  errors?: SchemaLike[];
  /** Optional flag indicating if the message is one-way (no response expected). */
  "one-way"?: boolean;
}

/**
 * Options for creating a protocol. They apply to all types in it: parameters,
 * responses, errors and named types. Only the union of a message's errors is
 * always wrapped, whatever `wrapUnions` is. Types that are already in `registry`
 * keep the options that they were created with.
 */
export interface ProtocolOptions extends CreateTypeOptions {}

/**
 * Options for configuring message transport behavior in RPC communications.
 * These options control aspects such as buffering, framing, transport mode,
 * and protocol exposure for schema discovery.
 */
export interface MessageTransportOptions {
  /**
   * The size of the buffer used for reading/writing data. When undefined,
   * the transport implementation determines the buffer size, often defaulting
   * to a reasonable value or unlimited capacity.
   */
  bufferSize?: number;
  /**
   * The maximum size of each frame in the message stream. Defaults to 8192.
   */
  frameSize?: number;
  /**
   * How messages are separated on a connection that stays open. Both ends have to
   * use the same. Defaults to "standard", the framing of the specification.
   *
   * "netty" is that of Java's `NettyTransceiver` and `NettyServer`, and of avsc
   * on any connection that stays open. It sends each message in one frame, so
   * `frameSize` does not apply, and an emitter can have 65,535 calls at a time.
   */
  framing?: "standard" | "netty";
  /**
   * What a listener does with its transport: "stateless" answers one request and
   * closes it (e.g., HTTP), and "stateful" answers requests until the client
   * closes it (e.g., WebSockets). Defaults to "stateless". An emitter does not
   * need it: it is stateful if it gets a transport, and stateless if it gets a
   * function that opens one.
   */
  mode?: "stateless" | "stateful";
  /**
   * Custom decoder for call request envelopes. Defaults to decodeCallRequestEnvelope.
   * It also gets the first message of avro-js on an open connection, which is a
   * handshake without a request.
   */
  requestDecoder?: CallRequestEnvelopeDecoder;
  /**
   * Whether a listener tells clients why a request failed. Defaults to
   * "production".
   *
   * In "development" they get the message of what a handler threw, or of why a
   * request or response does not fit its schema. That can contain anything, such
   * as the address of a database. In "production" they get a fixed text, such as
   * "internal error" or "invalid request for message: get". The `error` event of
   * the listener has the original in both.
   *
   * It does not matter for an `RpcError` with an error that the message declares,
   * or with a string: clients always get those.
   */
  environment?: "development" | "production";
  /**
   * Whether a listener sends its protocol to a client whose protocol it does not
   * know. Clients can then read it, for example with `discoverProtocol`, and
   * some other implementations do not work without it. Defaults to true.
   *
   * This is not access control: a client that sends any protocol of its own
   * always gets the server's, because it needs that to read the response.
   */
  exposeProtocol?: boolean;
  /**
   * Maximum size in bytes for incoming request payloads. This prevents DoS attacks
   * by limiting memory usage. Defaults to 10MB (10 * 1024 * 1024).
   */
  maxRequestSize?: number;
  /**
   * How many milliseconds a request can take. Infinity means that there is no
   * limit.
   *
   * For a listener it is the time to read the request and to handle it, 30000 by
   * default. When it is over, the client gets an error, and the `signal` in the
   * context of the handler is aborted. The listener cannot stop the handler.
   * Sending the response can take as long again.
   *
   * For an emitter it is the time of a whole call, and there is no limit by
   * default. When it is over, the call fails with a `TimeoutError`.
   */
  requestTimeout?: number;
}

/**
 * Context provided to message handlers during RPC processing.
 */
export interface ProtocolHandlerContext {
  /** Metadata map associated with the message. */
  metadata: MetadataMap;
  /**
   * The metadata to send with the response, or with the error. The handler can
   * add to it. The key `id` is replaced by the one of the request.
   */
  responseMetadata: MetadataMap;
  /** Is aborted when the time for the request is over. */
  signal: AbortSignal;
}

/**
 * Options for a single call.
 */
export interface CallOptions {
  /**
   * The metadata to send with the request. The key `id` is replaced by the
   * number of the request.
   */
  metadata?: MetadataInit | null;
  /**
   * Called with the metadata of the response, before the call is done. It is also
   * called when the response is an error.
   */
  onMetadata?: (metadata: MetadataMap) => void;
  /**
   * Stops the call when it is aborted. The call then fails with the reason of the
   * signal. The server can still have handled the request.
   */
  signal?: AbortSignal;
}

/**
 * Options for decoding call request envelopes.
 */
export interface CallRequestEnvelopeOptions {
  /** Whether to expect a handshake in the envelope. */
  expectHandshake?: boolean;
}

/**
 * Function type for decoding call request envelopes from a buffer.
 */
export type CallRequestEnvelopeDecoder = (
  buffer: ArrayBuffer,
  options?: CallRequestEnvelopeOptions,
) => Promise<CallRequestEnvelope>;

/**
 * Interface for a message listener in the RPC system.
 */
export interface MessageListener {
  /**
   * Protocol that produced this listener so handlers can inspect it.
   */
  readonly protocol: ProtocolLike;
}

/**
 * Function type for handling incoming messages.
 *
 * It returns the response. To fail with an error that the message declares, or
 * with a string for the client, it throws an `RpcError`. The client does not get
 * the details of anything else, unless the `environment` is "development".
 */
export type MessageHandler = (
  request: unknown,
  listener: MessageListener,
  context: ProtocolHandlerContext,
) => Promise<unknown> | unknown;

/**
 * Entry containing resolvers for request, response, and error schemas.
 */
export interface ResolverEntry {
  /** Optional resolver for the response schema. */
  response?: Resolver;
  /** Optional resolver for error schemas. */
  error?: Resolver;
  /** Optional resolver for the request schema. */
  request?: Resolver;
}

/**
 * The protocol of a client or server at the other end.
 */
export interface PeerProtocol {
  /** Whether the peer declares the message as one-way. */
  isOneWay(messageName: string): boolean;
  /**
   * Returns how to read a message of the peer.
   * @throws Error when the peer does not have the message, or has one that is not
   * compatible.
   */
  getResolvers(messageName: string): ResolverEntry;
}

/**
 * Represents an Avro RPC protocol instance, providing access to message definitions,
 * handlers, resolvers for schema compatibility, and protocol metadata.
 */
export interface ProtocolLike {
  /** The unique hash key identifying this protocol for compatibility checks. */
  hashKey: string;
  /** Returns the hash bytes used for protocol identification. */
  getHashBytes(): Uint8Array;
  /**
   * Return a shallow copy of the protocol messages map. Mutating the returned
   * map has no effect on the owning protocol.
   */
  getMessages(): ReadonlyMap<string, Message>;
  /**
   * Returns the message definition for `name`. The exposed message remains
   * immutable from the protocol's perspective.
   */
  getMessage(name: string): Message | undefined;
  /**
   * Returns a fresh array of message names to prevent external consumers from
   * mutating the internal tracking array.
   */
  getMessageNames(): readonly string[];
  /** Retrieves the message definition for the given message name. */
  getMessageDefinition(name: string): MessageDefinition | undefined;
  /** Gets the handler function for the specified message name. */
  getHandler(name: string): MessageHandler | undefined;
  /** Checks if the protocol of a client with the given hash key is known. */
  hasListenerResolvers(hashKey: string): boolean;
  /** Checks if the protocol of a server with the given hash key is known. */
  hasEmitterResolvers(hashKey: string): boolean;
  /** Remembers the protocol of a server, to read its responses. */
  ensureEmitterResolvers(hashKey: string, remote: ProtocolLike): void;
  /** Remembers the protocol of a client, to read its requests. */
  ensureListenerResolvers(hashKey: string, emitterProtocol: ProtocolLike): void;
  /**
   * Retrieves resolvers for the specified message of the server with the given
   * hash key, or undefined if its protocol is not known. Reading one of them
   * throws when that part of the server's message is not compatible.
   */
  getEmitterResolvers(
    hashKey: string,
    messageName: string,
  ): ResolverEntry | undefined;
  /**
   * Retrieves resolvers for the specified message of the client with the given
   * hash key, or undefined if its protocol is not known. Throws when the client
   * has no compatible message.
   */
  getListenerResolvers(
    hashKey: string,
    messageName: string,
  ): ResolverEntry | undefined;
  /**
   * Returns the protocol of the client with the given hash key, or undefined if
   * it is not known. A connection can keep it, also when it is forgotten here.
   */
  getClientProtocol(hashKey: string): PeerProtocol | undefined;
  /** Returns a string representation of the protocol. */
  toString(): string;
  /** Gets the name of the protocol. */
  getName(): string;
  /** Returns an array of named types defined in the protocol. */
  getNamedTypes(): NamedType[];
  /** Retrieves metadata information about the protocol. */
  getProtocolInfo(): ProtocolInfo;
}

/**
 * Metadata information about an Avro RPC protocol.
 */
export interface ProtocolInfo {
  /** The name of the protocol. */
  name: string;
  /** Optional namespace for the protocol. */
  namespace?: string;
  /** The unique hash key for the protocol. */
  hashKey: string;
  /** The hash bytes for protocol identification. */
  hashBytes: Uint8Array;
  /**
   * Fresh array to guarantee the caller can't mutate the recorded list.
   */
  messageNames: readonly string[];
}

/**
 * A factory function type for creating a ProtocolLike instance from a protocol definition.
 */
export type ProtocolFactory<T extends ProtocolLike = ProtocolLike> = (
  definition: ProtocolDefinition,
) => T;
