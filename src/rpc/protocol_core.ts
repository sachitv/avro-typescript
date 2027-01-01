import { createType } from "../type/create_type.ts";
import type { CreateTypeOptions } from "../type/create_type.ts";
import { NamedType } from "../schemas/complex/named_type.ts";
import type { Type } from "../schemas/type.ts";
import { md5FromString } from "../internal/crypto/md5.ts";
import { Message } from "./definitions/message_definition.ts";
import type {
  CallOptions,
  MessageDefinition,
  MessageHandler,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolDefinition,
  ProtocolLike,
  ProtocolOptions,
  ResolverEntry,
} from "./definitions/protocol_definitions.ts";
import {
  bytesToHex,
  namespaceOf,
  normalizeProtocolName,
  stringifyProtocol,
} from "./protocol/protocol_helpers.ts";
import { PeerProtocols } from "./protocol/peer_protocols.ts";
import { StatefulListener } from "./message_endpoint/stateful_listener.ts";
import { StatefulEmitter } from "./message_endpoint/stateful_emitter.ts";
import { StatelessListener } from "./message_endpoint/listener.ts";
import type { MessageListener } from "./message_endpoint/listener.ts";
import { StatelessEmitter } from "./message_endpoint/emitter.ts";
import type { MessageEmitter } from "./message_endpoint/emitter.ts";
import type {
  BinaryDuplexLike,
  StatelessTransportFactory,
} from "./protocol/transports/transport_helpers.ts";

/**
 * How many protocols of clients a protocol remembers. Any client can send new
 * ones, so there has to be a limit. Forgetting one only means that the client
 * has to send it again.
 *
 * There is none for servers: a client chooses those, and a server does not send
 * its protocol again to an emitter that has its hash.
 */
const MAX_CLIENT_PROTOCOLS = 100;
/**
 * How many characters the texts of those protocols can have together. In memory a
 * protocol takes about 20 times as much as its text.
 */
const MAX_CLIENT_PROTOCOLS_LENGTH = 4 * 1024 * 1024;

/** The errors of a message that a server does not have. */
const UNDECLARED_ERROR = createType(["string"]);

function lazy<T>(create: () => T): () => T {
  let value: T | undefined;
  return () => value ??= create();
}

/**
 * Core Avro RPC protocol representation that validates schemas, hashes the
 * protocol definition, and coordinates message handlers and transports.
 */
export class Protocol implements ProtocolLike {
  #name: string;
  #namespace?: string;
  #messages: Map<string, Message>;
  #types: Map<string, Type>;
  /** The types that are defined outside the messages. */
  #declared: readonly Type[];
  #parent?: Protocol;
  #handlers = new Map<string, MessageHandler>();

  #hashBytes: Uint8Array;
  #hashKey: string;

  #servers = new PeerProtocols(
    (name, server) => this.#createEmitterResolvers(name, server),
  );
  #clients = new PeerProtocols(
    (name, client) => this.#createListenerResolvers(name, client),
    MAX_CLIENT_PROTOCOLS,
    MAX_CLIENT_PROTOCOLS_LENGTH,
  );

  private constructor(
    name: string,
    namespace: string | undefined,
    messages: Map<string, Message>,
    types: Map<string, Type>,
    declared: readonly Type[],
    parent?: Protocol,
  ) {
    this.#name = name;
    this.#namespace = namespace;
    this.#messages = messages;
    this.#types = types;
    this.#declared = declared;
    this.#parent = parent;

    this.#hashBytes = md5FromString(this.toString());
    this.#hashKey = bytesToHex(this.#hashBytes);
  }

  /**
   * Creates a new Protocol instance from a definition.
   * @param attrs The protocol definition object.
   * @param opts Protocol creation options.
   * @returns A new Protocol instance.
   */
  static create(
    attrs: ProtocolDefinition,
    opts: ProtocolOptions = {},
  ): Protocol {
    const name = normalizeProtocolName(
      attrs.protocol,
      attrs.namespace ?? opts.namespace,
    );
    const registry = opts.registry ?? new Map<string, Type>();
    // As for a schema, a name with dots in it says what the namespace is.
    const namespace = namespaceOf(name);
    const createOpts: CreateTypeOptions = {
      ...opts,
      namespace,
      registry,
    };

    const before = [...registry];
    try {
      for (const schema of attrs.types ?? []) {
        createType(schema, createOpts);
      }
      const declared = [...registry.values()];
      const messages = new Map<string, Message>();
      for (
        const [messageName, definition] of Object.entries(attrs.messages ?? {})
      ) {
        messages.set(
          messageName,
          new Message(messageName, definition, createOpts),
        );
      }
      return new Protocol(
        name,
        namespace || undefined,
        messages,
        registry,
        declared,
      );
    } catch (error) {
      // Leaves a shared registry as it was, so that a corrected protocol can
      // define the same names.
      registry.clear();
      for (const [typeName, type] of before) {
        registry.set(typeName, type);
      }
      throw error;
    }
  }

  /**
   * Creates a subprotocol sharing the same context but without a parent reference.
   * @returns A new Protocol instance.
   */
  subprotocol(): Protocol {
    return new Protocol(
      this.#name,
      this.#namespace,
      this.#messages,
      this.#types,
      this.#declared,
      this,
    );
  }

  /**
   * Gets the protocol name.
   */
  getName(): string {
    return this.#name;
  }

  /**
   * Returns the string representation of the protocol (JSON).
   */
  toString(): string {
    return stringifyProtocol(this, this.#declared);
  }

  /**
   * Gets the MD5 hash of the protocol as a hex string.
   */
  get hashKey(): string {
    return this.#hashKey;
  }

  /**
   * Gets the MD5 hash of the protocol as bytes.
   */
  getHashBytes(): Uint8Array {
    return this.#hashBytes.slice();
  }

  /**
   * Gets all messages defined in the protocol.
   */
  getMessages(): Map<string, Message> {
    return this.#messages;
  }

  /**
   * Gets all named types defined in the protocol.
   */
  getNamedTypes(): NamedType[] {
    const named: NamedType[] = [];
    for (const type of this.#types.values()) {
      if (type instanceof NamedType) {
        named.push(type);
      }
    }
    return named;
  }

  /**
   * Gets a specific message by name.
   */
  getMessage(name: string): Message | undefined {
    return this.#messages.get(name);
  }

  /**
   * Gets the names of all messages in the protocol.
   */
  getMessageNames(): readonly string[] {
    return Array.from(this.#messages.keys());
  }

  /**
   * Gets the definition of a specific message.
   */
  getMessageDefinition(name: string): MessageDefinition | undefined {
    const message = this.#messages.get(name);
    if (!message) {
      return undefined;
    }
    const json = message.toJSON();
    // Type assertion is safe here since Message.toJSON() returns a structure
    // compatible with MessageDefinition
    return json as unknown as MessageDefinition;
  }

  /**
   * Gets summary information about the protocol.
   */
  getProtocolInfo(): import("./definitions/protocol_definitions.ts").ProtocolInfo {
    return {
      name: this.#name,
      namespace: this.#namespace,
      hashKey: this.#hashKey,
      hashBytes: this.#hashBytes,
      messageNames: this.getMessageNames(),
    };
  }

  /**
   * Gets a type definition by name.
   */
  getType(name: string): Type | undefined {
    return this.#types.get(name);
  }

  /**
   * Registers a message handler for a specific message name.
   */
  on(name: string, handler: MessageHandler): this {
    if (!this.#messages.has(name)) {
      throw new Error(`unknown message: ${name}`);
    }
    this.#handlers.set(name, handler);
    return this;
  }

  /**
   * Emits a message using the provided emitter.
   * @param name The name of the message to emit.
   * @param request The request payload.
   * @param emitter The emitter to use.
   * @param options Metadata for the request, and ways to stop the call.
   * @returns The response, or undefined for a one-way message.
   * @throws RpcError when the server responds with an error.
   */
  async emit(
    name: string,
    request: unknown,
    emitter: MessageEmitter,
    options?: CallOptions,
  ): Promise<unknown> {
    const message = this.#messages.get(name);
    if (!message) {
      throw new Error(`unknown message: ${name}`);
    }
    if (emitter.protocol.hashKey !== this.hashKey) {
      throw new Error("invalid emitter");
    }
    return await emitter.send(message, request, options);
  }

  /**
   * Creates a new message emitter for this protocol.
   * @param transport A connection that the emitter uses for all calls until it is
   * destroyed, or a function that opens one for each request.
   * @param opts Transport options.
   */
  createEmitter(
    transport: BinaryDuplexLike | StatelessTransportFactory,
    opts: MessageTransportOptions = {},
  ): MessageEmitter {
    if (typeof transport === "function") {
      return new StatelessEmitter(this, transport, opts, Protocol.create);
    }
    return new StatefulEmitter(this, transport, opts, Protocol.create);
  }

  /**
   * Creates a new message listener for this protocol.
   * @param transport The transport instance.
   * @param opts Transport options.
   */
  createListener(
    transport: BinaryDuplexLike,
    opts: MessageTransportOptions = {},
  ): MessageListener {
    if (opts.mode === "stateful") {
      return new StatefulListener(this, transport, opts, Protocol.create);
    }
    return new StatelessListener(this, transport, opts, Protocol.create);
  }

  /**
   * Gets the handler registered for a specific message.
   */
  getHandler(name: string): MessageHandler | undefined {
    const handler = this.#handlers.get(name);
    if (handler) {
      return handler;
    }
    return this.#parent?.getHandler(name);
  }

  /**
   * Gets schema resolvers for an emitter (client) given a server hash.
   * @returns The resolvers, or undefined if the server's protocol is not known.
   * Reading the one for responses throws an error when the server does not have
   * the message, and each does when it is not compatible.
   */
  getEmitterResolvers(
    hashKey: string,
    messageName: string,
  ): ResolverEntry | undefined {
    return this.#servers.get(hashKey)?.getResolvers(messageName);
  }

  /**
   * Gets schema resolvers for a listener (server) given a client hash.
   * @returns The resolvers, or undefined if the client's protocol is not known.
   * @throws Error when the client does not have the message, or has one that is
   * not compatible.
   */
  getListenerResolvers(
    hashKey: string,
    messageName: string,
  ): ResolverEntry | undefined {
    return this.#clients.get(hashKey)?.getResolvers(messageName);
  }

  /**
   * Gets the protocol of a client given its hash. It can be kept for as long as
   * the client is connected.
   */
  getClientProtocol(hashKey: string): PeerProtocol | undefined {
    return this.#clients.get(hashKey);
  }

  /**
   * Checks if the protocol with the given client hash is known.
   */
  hasListenerResolvers(hashKey: string): boolean {
    return this.#clients.has(hashKey);
  }

  /**
   * Checks if the protocol with the given server hash is known.
   */
  hasEmitterResolvers(hashKey: string): boolean {
    return this.#servers.has(hashKey);
  }

  /**
   * Remembers the protocol of a server. Whether its messages are compatible is
   * only checked for those that are used.
   */
  ensureEmitterResolvers(hashKey: string, remote: ProtocolLike): void {
    this.#servers.add(hashKey, remote);
  }

  /**
   * Remembers the protocol of a client. Whether its messages are compatible is
   * only checked for those that are used.
   */
  ensureListenerResolvers(
    hashKey: string,
    emitterProtocol: ProtocolLike,
  ): void {
    this.#clients.add(hashKey, emitterProtocol);
  }

  #createEmitterResolvers(name: string, server: ProtocolLike): ResolverEntry {
    const local = this.#messages.get(name)!;
    const remote = server.getMessage(name);
    // Each is only made when it is used. The error of a server can be read if the
    // responses are not compatible, or if it does not have the message at all.
    const response = lazy(() => {
      if (!remote) {
        throw new Error(`missing server message: ${name}`);
      }
      return local.responseType.createResolver(remote.responseType);
    });
    const error = lazy(() =>
      local.errorType.createResolver(remote?.errorType ?? UNDECLARED_ERROR)
    );
    return {
      get response() {
        return response();
      },
      get error() {
        return error();
      },
    };
  }

  #createListenerResolvers(name: string, client: ProtocolLike): ResolverEntry {
    const remote = client.getMessage(name);
    if (!remote) {
      throw new Error(`missing client message: ${name}`);
    }
    return {
      request: this.#messages.get(name)!.requestType.createResolver(
        remote.requestType,
      ),
    };
  }
}
