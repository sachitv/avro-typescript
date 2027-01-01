import { toRequiredMetadataMap } from "../protocol/wire_format/metadata.ts";
import {
  decodeCallResponseEnvelope,
  encodeCallRequest,
} from "../protocol/wire_format/messages.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import type {
  HandshakeRequestInit,
  HandshakeResponseMessage,
} from "../protocol/wire_format/handshake.ts";
import {
  bytesToHex,
  metadataWithId,
  toArrayBuffer,
} from "../protocol/protocol_helpers.ts";
import type {
  CallOptions,
  MessageTransportOptions,
  ProtocolFactory,
  ProtocolLike,
  ResolverEntry,
} from "../definitions/protocol_definitions.ts";
import { abandon, abortAfter, untilAborted } from "./abort.ts";
import { MessageEndpoint } from "./base.ts";
import type { Message } from "../definitions/message_definition.ts";
import type { BinaryDuplexLike } from "../protocol/transports/transport_helpers.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { readPeerProtocol } from "../protocol/peer_protocols.ts";
import { readResponsePayload, readSingleMessage } from "./helpers.ts";

/**
 * Abstract base class for message emitters in Avro RPC.
 * Manages server hash, destruction state, and handshake protocol for RPC communication.
 */
export abstract class MessageEmitter extends MessageEndpoint {
  #serverHash: Uint8Array;
  #serverHashKey: string;
  #destroyed = false;
  readonly #protocolFactory?: ProtocolFactory;

  /**
   * Initializes the emitter with protocol and options, setting initial server hash.
   * @param protocol The Avro protocol.
   * @param opts Transport options.
   * @param protocolFactory Creates the protocols that servers send. Without it,
   * the emitter can only talk to a server with the same protocol.
   */
  protected constructor(
    protocol: ProtocolLike,
    opts: MessageTransportOptions,
    protocolFactory?: ProtocolFactory,
  ) {
    super(protocol, opts);
    this.#protocolFactory = protocolFactory;
    this.#serverHash = protocol.getHashBytes();
    this.#serverHashKey = protocol.hashKey;
  }

  /**
   * Gets whether the emitter has been destroyed.
   */
  get destroyed(): boolean {
    return this.#destroyed;
  }

  /**
   * Destroys the emitter, marking it as destroyed and dispatching end-of-transmission.
   */
  destroy(): void {
    if (!this.#destroyed) {
      this.#destroyed = true;
      this.dispatchEot(0);
    }
  }

  /**
   * Gets the current server hash bytes.
   */
  protected get serverHash(): Uint8Array {
    return this.#serverHash;
  }

  /**
   * Updates the server hash with new bytes and recomputes the hex key.
   * @param bytes The new server hash bytes.
   */
  protected updateServerHash(bytes: Uint8Array): void {
    this.#serverHash = bytes.slice();
    this.#serverHashKey = bytesToHex(bytes);
  }

  /**
   * Gets the current server hash as a hex string key.
   */
  protected get serverHashKey(): string {
    return this.#serverHashKey;
  }

  /**
   * Builds a handshake request object with client/server hashes and optional protocol.
   * @param omitProtocol Whether to omit the client protocol string.
   * @returns The handshake request data.
   */
  protected buildHandshakeRequest(omitProtocol: boolean): {
    clientHash: Uint8Array;
    clientProtocol: string | null;
    serverHash: Uint8Array;
  } {
    return {
      clientHash: this.protocol.getHashBytes(),
      clientProtocol: omitProtocol ? null : this.protocol.toString(),
      serverHash: this.#serverHash,
    };
  }

  /**
   * Finalizes the handshake by dispatching its event and remembering the
   * server's protocol, if it came with the response.
   * @param request The handshake request.
   * @param response The handshake response.
   * @returns Whether to send the request again with the client's protocol, and
   * the hash of the protocol that the server used for its response.
   * @throws Error when the server refuses the client's protocol, or when the
   * server's protocol is not valid.
   */
  protected finalizeHandshake(
    request: HandshakeRequestInit,
    response: HandshakeResponseMessage,
  ): { retry: boolean; serverHash: Uint8Array } {
    this.dispatchHandshake(request, response);
    const { match, serverHash, serverProtocol } = response;
    const retry = match === "NONE";
    if (retry && request.clientProtocol) {
      const reason = response.meta?.get("error");
      throw new Error(
        reason
          ? new TextDecoder().decode(reason)
          : "The server did not accept the client's protocol.",
      );
    }
    if (!serverHash) {
      // The one in the request was right. The emitter's own can have changed
      // since, when calls overlap.
      return { retry, serverHash: request.serverHash };
    }
    const hashKey = bytesToHex(serverHash);
    if (
      serverProtocol && this.#protocolFactory && !this.#isKnownServer(hashKey)
    ) {
      this.protocol.ensureEmitterResolvers(
        hashKey,
        readPeerProtocol(serverProtocol, serverHash, this.#protocolFactory),
      );
    }
    // A server only sends its protocol when it gets another hash than its own.
    // So the emitter cannot use this hash before it has the protocol.
    if (this.#isKnownServer(hashKey)) {
      this.updateServerHash(serverHash);
    }
    return { retry, serverHash };
  }

  /**
   * Returns how to read the server's response to a message.
   * @param serverHash The hash from `finalizeHandshake`.
   * @param message The message.
   * @returns The resolvers, or undefined if the server has the same protocol.
   * @throws Error when the server's protocol is not known, or has no compatible
   * message.
   */
  protected getResponseResolvers(
    serverHash: Uint8Array,
    message: Message,
  ): ResolverEntry | undefined {
    const hashKey = bytesToHex(serverHash);
    if (!this.#isKnownServer(hashKey)) {
      throw new Error("The server has another protocol, but did not send it.");
    }
    return this.protocol.getEmitterResolvers(hashKey, message.name);
  }

  #isKnownServer(hashKey: string): boolean {
    return hashKey === this.protocol.hashKey ||
      this.protocol.hasEmitterResolvers(hashKey);
  }

  /**
   * Sends an RPC message with the given request data.
   * @param message The message definition.
   * @param request The request payload.
   * @param options Metadata for the request, and ways to stop the call.
   * @returns Promise resolving to the response or undefined for one-way calls.
   * @throws RpcError when the server responds with an error.
   */
  abstract send(
    message: Message,
    request: unknown,
    options?: CallOptions,
  ): Promise<unknown>;
}

/**
 * Stateless implementation of MessageEmitter for Avro RPC.
 * Creates a new transport connection for each RPC call, enabling stateless communication.
 * Handles encoding requests, performing handshakes, decoding responses, and tracking pending calls.
 */
export class StatelessEmitter extends MessageEmitter {
  #transportFactory: () => Promise<BinaryDuplexLike>;
  #pending = new Set<AbortController>();
  #requestTimeout: number;
  #nextId = 1;

  /**
   * Initializes the stateless emitter with protocol, transport factory, options, and protocol factory.
   * @param protocol The Avro protocol.
   * @param transportFactory Factory function to create binary duplex transports.
   * @param opts Transport options.
   * @param protocolFactory Factory to create protocols from JSON.
   */
  constructor(
    protocol: ProtocolLike,
    transportFactory: () => Promise<BinaryDuplexLike>,
    opts: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
  ) {
    super(protocol, opts, protocolFactory);
    this.#transportFactory = transportFactory;
    this.#requestTimeout = opts.requestTimeout ?? Infinity;
  }

  /**
   * Destroys the emitter. Stops all pending calls, which then fail.
   */
  override destroy(): void {
    if (this.destroyed) {
      return;
    }
    for (const call of this.#pending) {
      call.abort(new Error("emitter destroyed"));
    }
    super.destroy();
  }

  /**
   * Sends an RPC message and waits for the response. There is also one for a
   * one-way message, as only that tells whether the server has accepted it.
   * @param message The message to send.
   * @param request The request data.
   * @param options Metadata for the request, and ways to stop the call.
   * @returns Promise resolving to the response, or undefined for a one-way message.
   * @throws RpcError when the server responds with an error.
   */
  async send(
    message: Message,
    request: unknown,
    options: CallOptions = {},
  ): Promise<unknown> {
    if (this.destroyed) {
      throw new Error("emitter destroyed");
    }
    const { signal } = options;
    signal?.throwIfAborted();

    const call = new AbortController();
    const stop = () => call.abort(signal!.reason);
    signal?.addEventListener("abort", stop);
    const stopTimer = abortAfter(
      call,
      this.#requestTimeout,
      () =>
        new DOMException(
          `The call took longer than ${this.#requestTimeout} ms.`,
          "TimeoutError",
        ),
    );
    this.#pending.add(call);
    try {
      // Not only the exchange, as listeners and callbacks can stop a call too.
      return await untilAborted(
        this.#performCall(message, request, options, call.signal),
        call.signal,
      );
    } finally {
      this.#pending.delete(call);
      stopTimer();
      signal?.removeEventListener("abort", stop);
    }
  }

  /**
   * Performs the actual RPC call. Sends the request again, with the client's
   * protocol, to a server that does not know it yet.
   * @returns Promise resolving to response payload or undefined for one-way.
   */
  async #performCall(
    message: Message,
    request: unknown,
    { metadata: init, onMetadata }: CallOptions,
    signal: AbortSignal,
  ): Promise<unknown> {
    // Once, as an iterator has nothing left for a second request.
    const metadata = toRequiredMetadataMap(init);
    let omitProtocol = true;
    while (true) {
      const handshake = this.buildHandshakeRequest(omitProtocol);
      const encoded = await encodeCallRequest({
        handshake,
        metadata: metadataWithId(this.#nextId++, metadata),
        messageName: message.name,
        request,
        requestType: message.requestType,
      });
      signal.throwIfAborted();
      const payload = await this.#exchange(encoded, signal);
      const envelope = await decodeCallResponseEnvelope(
        toArrayBuffer(payload),
        { expectHandshake: true },
      );
      const { retry, serverHash } = this.finalizeHandshake(
        handshake,
        envelope.handshake!,
      );
      if (retry) {
        omitProtocol = false;
        continue;
      }
      onMetadata?.(envelope.metadata);
      if (message.oneWay && !envelope.isError) {
        return undefined;
      }
      const resolvers = this.getResponseResolvers(serverHash, message);
      return await readResponsePayload(envelope, message, resolvers);
    }
  }

  /** Sends a request over a new transport, and reads the response. */
  async #exchange(
    request: Uint8Array,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const opening =
      (async () => toBinaryDuplex(await this.#transportFactory()))();
    const exchange = async () => {
      const { readable, writable } = await opening;
      signal.throwIfAborted();
      await writable.write(
        frameMessage(request, { frameSize: this.frameSize }),
      );
      await writable.close();
      return await readSingleMessage(readable);
    };
    try {
      return await untilAborted(exchange(), signal);
    } catch (error) {
      // The transport can still be opening, so nothing waits for this.
      opening.then((duplex) => abandon(duplex, error), () => {});
      throw error;
    }
  }
}
