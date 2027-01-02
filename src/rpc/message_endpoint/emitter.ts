import { requireStandardFraming } from "../protocol/connection_framing.ts";
import { toRequiredMetadataMap } from "../protocol/wire_format/metadata.ts";
import {
  decodeCallResponseEnvelope,
  encodeCallRequest,
} from "../protocol/wire_format/messages.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import {
  type HandshakeRequestInit,
  type HandshakeResponseMessage,
  readHandshakeResponseFromTap,
} from "../protocol/wire_format/handshake.ts";
import { ReadableTap } from "../../serialization/tap.ts";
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
import { MessageEndpoint } from "./base.ts";
import type { Message } from "../definitions/message_definition.ts";
import type { BinaryDuplexLike } from "../protocol/transports/transport_helpers.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { PendingCalls } from "./pending_calls.ts";
import { readPeerProtocol } from "../protocol/peer_protocols.ts";
import {
  exchangeMessage,
  exchangeOverNewTransport,
  PING,
  readResponsePayload,
  type RequestContent,
} from "./helpers.ts";

/**
 * Abstract base class for message emitters in Avro RPC.
 * Manages server hash, destruction state, and handshake protocol for RPC communication.
 */
export abstract class MessageEmitter extends MessageEndpoint {
  #serverHash: Uint8Array;
  #serverHashKey: string;
  #destroyed = false;
  #closing = false;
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
    this.markDestroyed(0);
  }

  /**
   * Waits for the calls that are not done, and then destroys the emitter. Later
   * calls fail. To stop waiting, use `destroy()`.
   * @returns A promise that does not fail, also if a call does.
   */
  async close(): Promise<void> {
    this.#closing = true;
    // An emitter of your own can wait for its calls in a way that fails.
    await this.waitForCalls().catch(() => {});
    // The callers get their results first, as there can be nothing after this.
    await new Promise((resolve) => setTimeout(resolve));
    this.destroy();
  }

  /** Throws if the emitter takes no more calls. */
  protected assertOpen(): void {
    if (this.#closing) {
      throw new Error("emitter closed");
    }
  }

  /**
   * Waits until no call is pending, for `close`. An emitter of your own has to
   * override it, as this one does not know its calls and does not wait.
   */
  protected waitForCalls(): Promise<void> {
    return Promise.resolve();
  }

  /**
   * Marks the emitter as destroyed and dispatches end-of-transmission, if that has
   * not happened yet.
   * @param pending How many calls are interrupted.
   */
  protected markDestroyed(pending: number): void {
    if (!this.#destroyed) {
      this.#destroyed = true;
      this.dispatchEot(pending);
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

  /**
   * Checks that the server answers, without calling a handler. It also does the
   * handshake, if that is not done yet.
   *
   * It sends a request without a message name, which the specification has for
   * this. A server that does not know it answers with an error. That counts too.
   * @param options A signal that stops waiting for the answer.
   * @throws Error when there is no answer, or when the server refuses the protocol.
   */
  ping(_options?: Pick<CallOptions, "signal">): Promise<void> {
    return Promise.reject(new Error("This emitter cannot send a ping."));
  }
}

/**
 * Stateless implementation of MessageEmitter for Avro RPC.
 * Creates a new transport connection for each RPC call, enabling stateless communication.
 * Handles encoding requests, performing handshakes, decoding responses, and tracking pending calls.
 */
export class StatelessEmitter extends MessageEmitter {
  #transportFactory: () => Promise<BinaryDuplexLike>;
  #calls: PendingCalls;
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
    requireStandardFraming(opts);
    this.#transportFactory = transportFactory;
    this.#calls = new PendingCalls(opts.requestTimeout ?? Infinity);
  }

  /**
   * Destroys the emitter. Stops all pending calls, which then fail.
   */
  override destroy(): void {
    if (this.destroyed) {
      return;
    }
    this.markDestroyed(this.#calls.size);
    this.#calls.abort(new Error("emitter destroyed"));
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
    const content = {
      messageName: message.name,
      request,
      requestType: message.requestType,
    };
    return await this.#run(options.signal, async (signal) => {
      const { response, serverHash } = await this.#shakeHands(
        content,
        options.metadata,
        signal,
      );
      const envelope = await decodeCallResponseEnvelope(response, {
        expectHandshake: false,
      });
      options.onMetadata?.(envelope.metadata);
      if (message.oneWay && !envelope.isError) {
        return undefined;
      }
      const resolvers = this.getResponseResolvers(serverHash, message);
      return await readResponsePayload(envelope, message, resolvers);
    });
  }

  /** Checks that the server answers. Opens a transport, like a call. */
  override async ping(
    { signal }: Pick<CallOptions, "signal"> = {},
  ): Promise<void> {
    // What follows the handshake is not read, as not all servers send the same.
    await this.#run(
      signal,
      (signal) => this.#shakeHands(PING, undefined, signal),
    );
  }

  /** Waits for the calls that are not done. */
  protected override waitForCalls(): Promise<void> {
    return this.#calls.waitUntilEmpty();
  }

  async #run<T>(
    callerSignal: AbortSignal | undefined,
    call: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    if (this.destroyed) {
      throw new Error("emitter destroyed");
    }
    this.assertOpen();
    return await this.#calls.run(callerSignal, call);
  }

  /**
   * Sends a request with a handshake. Sends it again, with the client's protocol,
   * to a server that does not know that yet.
   * @returns What follows the handshake in the response, and the hash of the
   * server's protocol.
   */
  async #shakeHands(
    content: RequestContent,
    init: CallOptions["metadata"],
    signal: AbortSignal,
  ): Promise<{ response: Uint8Array; serverHash: Uint8Array }> {
    // Once, as an iterator has nothing left for a second request.
    const metadata = toRequiredMetadataMap(init);
    let omitProtocol = true;
    while (true) {
      const handshake = this.buildHandshakeRequest(omitProtocol);
      const encoded = await encodeCallRequest({
        handshake,
        metadata: metadataWithId(this.#nextId++, metadata),
        ...content,
      });
      signal.throwIfAborted();
      const payload = await this.#exchange(encoded, signal);
      const tap = new ReadableTap(toArrayBuffer(payload));
      const { retry, serverHash } = this.finalizeHandshake(
        handshake,
        await readHandshakeResponseFromTap(tap),
      );
      if (!retry) {
        return { response: payload.subarray(tap.getPos()), serverHash };
      }
      omitProtocol = false;
    }
  }

  /** Sends a request over a new transport, and reads the response. */
  async #exchange(
    request: Uint8Array,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    return await exchangeOverNewTransport(
      async () => toBinaryDuplex(await this.#transportFactory()),
      (duplex) =>
        exchangeMessage(
          duplex,
          frameMessage(request, { frameSize: this.frameSize }),
        ),
      signal,
    );
  }
}
