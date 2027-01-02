import type {
  CallRequestEnvelopeDecoder,
  MessageTransportOptions,
  PeerProtocol,
  ProtocolFactory,
  ProtocolLike,
} from "../definitions/protocol_definitions.ts";
import { getConnectionFraming } from "../protocol/connection_framing.ts";
import { MessageReader } from "../protocol/message_reader.ts";
import { MessageWriter } from "../protocol/message_writer.ts";
import { toArrayBuffer } from "../protocol/protocol_helpers.ts";
import {
  type BinaryDuplex,
  type BinaryDuplexLike,
  toBinaryDuplex,
} from "../protocol/transports/transport_helpers.ts";
import {
  encodeHandshakeResponse,
  type HandshakeRequestMessage,
  type HandshakeResponseInit,
  readHandshakeRequestFromTap,
} from "../protocol/wire_format/handshake.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import {
  type CallRequestEnvelope,
  decodeCallRequestEnvelope,
} from "../protocol/wire_format/messages.ts";
import { abandon, abortAfter } from "./abort.ts";
import { MessageListener } from "./listener.ts";
import { RequestHandler } from "./request_handler.ts";

/** How many requests of one connection are handled at the same time. */
const MAX_ACTIVE_REQUESTS = 100;

/** How many times a client can send a protocol that is refused. */
const MAX_REFUSALS = 2;

/** What the handshake tells about the client. */
interface Client {
  /** Its protocol, if it is not the same as the listener's. */
  protocol?: PeerProtocol;
  /** Whether it expects the positive of a negative id. */
  negatesIds: boolean;
}

/**
 * Reads a message that is only a handshake. Apache's avro-js starts a connection
 * with one, and not with a handshake that is followed by a request.
 * @param message The first message of a connection.
 * @returns The handshake, or undefined if the message is anything else.
 */
async function readOnlyHandshake(
  message: Uint8Array,
): Promise<HandshakeRequestMessage | undefined> {
  const tap = new ReadableTap(toArrayBuffer(message));
  try {
    const handshake = await readHandshakeRequestFromTap(tap);
    return tap.getPos() === message.length ? handshake : undefined;
  } catch {
    // The decoder of requests tells what is wrong, or reads another format.
    return undefined;
  }
}

/**
 * Listener that answers the requests of a connection until the client closes it.
 *
 * Requests are handled at the same time. Responses to requests with an `id` of
 * four bytes in their metadata are sent as soon as they are ready, and carry that
 * id. The others are sent in the order of the requests. Apache's avro-js expects
 * the positive of its negative ids, so a client that starts like it gets that.
 * With Netty framing each request has a serial, which takes the place of the id.
 */
export class StatefulListener extends MessageListener {
  readonly #duplex: BinaryDuplex;
  readonly #reader: MessageReader;
  readonly #writer: MessageWriter;
  readonly #handler: RequestHandler;
  readonly #requestDecoder: CallRequestEnvelopeDecoder;
  readonly #hasOwnDecoder: boolean;
  readonly #requestTimeout: number;
  readonly #active = new Map<Promise<void>, AbortController>();
  readonly #runPromise: Promise<void>;
  /** The last request whose response has to be sent in order. */
  #lastInOrder: Promise<void> = Promise.resolve();
  #destroyed = false;

  /**
   * Creates a listener, and starts to read requests.
   * @param protocol The protocol definition.
   * @param transport The connection.
   * @param opts Configuration options.
   * @param protocolFactory Creates the protocol that the client sends.
   */
  constructor(
    protocol: ProtocolLike,
    transport: BinaryDuplexLike,
    opts: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
  ) {
    super(protocol, opts);
    this.#requestTimeout = opts.requestTimeout ?? 30_000;
    this.#hasOwnDecoder = opts.requestDecoder !== undefined;
    this.#requestDecoder = opts.requestDecoder ?? decodeCallRequestEnvelope;
    this.#duplex = toBinaryDuplex(transport);
    const framing = getConnectionFraming(opts);
    this.#reader = new MessageReader(this.#duplex.readable, {
      framing,
      maxSize: opts.maxRequestSize ?? 10 * 1024 * 1024,
      timeout: this.#requestTimeout,
    });
    this.#writer = new MessageWriter(
      this.#duplex.writable,
      this.frameSize,
      this.#requestTimeout,
      framing,
    );
    this.#handler = new RequestHandler(
      this,
      opts,
      protocolFactory,
      (error) => this.dispatchError(error),
    );
    this.#runPromise = this.#run();
  }

  /**
   * Stops reading requests, and closes the connection when those that it has are
   * answered.
   * @param noWait Whether to answer them with an error, instead of waiting for
   * their handlers.
   */
  destroy(noWait = false): void {
    const reason = new Error("listener destroyed");
    if (noWait) {
      for (const controller of this.#active.values()) {
        controller.abort(reason);
      }
    }
    this.#destroyed = true;
    this.#reader.stop(reason);
  }

  /**
   * Waits until the connection is closed.
   */
  override waitForClose(): Promise<void> {
    return this.#runPromise;
  }

  async #run(): Promise<void> {
    let reason: unknown;
    try {
      const client = await this.#connect();
      while (client) {
        // Before reading, so that the client has to wait too.
        if (this.#active.size >= MAX_ACTIVE_REQUESTS) {
          await Promise.race(this.#active.keys());
        }
        const request = await this.#reader.next();
        if (!request) {
          break;
        }
        const { payload, serial } = request;
        const envelope = await this.#requestDecoder(toArrayBuffer(payload), {
          expectHandshake: false,
        });
        this.#start(envelope, client, { serial });
      }
    } catch (error) {
      reason = error;
      if (!this.#destroyed) {
        this.dispatchError(error);
      }
    }
    const pending = this.#active.size;
    await Promise.all(this.#active.keys());
    const closing = abandon({
      readable: this.#duplex.readable,
      writable: { abort: () => this.#duplex.writable.close() },
    }, reason);
    if (reason === undefined) {
      // After an error, closing can also take forever.
      await closing;
    }
    this.#destroyed = true;
    this.dispatchEot(pending);
  }

  /**
   * Answers requests with a handshake until one of them succeeds.
   * @returns The client, or undefined if the connection ends before that.
   * @throws Error when the client has sent its protocol, and that is refused again.
   */
  async #connect(): Promise<Client | undefined> {
    let request;
    let refusals = 0;
    while ((request = await this.#reader.next())) {
      const { payload, serial } = request;
      const onlyHandshake = this.#hasOwnDecoder
        ? undefined
        : await readOnlyHandshake(payload);
      const envelope = onlyHandshake
        ? undefined
        : await this.#requestDecoder(toArrayBuffer(payload), {
          expectHandshake: true,
        });
      const handshake = onlyHandshake ?? envelope?.handshake;
      if (!handshake) {
        throw new Error("missing handshake request");
      }
      const { client, response } = this.#handler.negotiate(handshake);
      this.dispatchHandshake(handshake, response);
      if (envelope && response.match !== "NONE") {
        // The client only knows that it is connected when it has the response, so
        // it does not send another request before that.
        const connected = { protocol: client, negatesIds: false };
        await this.#start(envelope, connected, { handshake: response, serial });
        return connected;
      }
      await this.#writer.write(await encodeHandshakeResponse(response), serial);
      if (response.match !== "NONE") {
        return { protocol: client, negatesIds: serial === undefined };
      }
      // Without a protocol, the client has to try again with it.
      if (handshake.clientProtocol !== null && ++refusals === MAX_REFUSALS) {
        throw new Error("The protocol of the client was refused again.");
      }
    }
    return undefined;
  }

  /** Handles a request, without waiting for the ones before it. */
  #start(
    envelope: CallRequestEnvelope,
    { protocol: client, negatesIds }: Client,
    { handshake, serial }: {
      handshake?: HandshakeResponseInit;
      serial?: number;
    },
  ): Promise<void> {
    const controller = new AbortController();
    const stopTimer = abortAfter(
      controller,
      this.#requestTimeout,
      () => new Error("request timeout"),
    );
    const { messageName, metadata } = envelope;
    // The client decides whether it waits for a response.
    const isOneWay = !handshake &&
      (client
        ? client.isOneWay(messageName)
        : this.protocol.getMessage(messageName)?.oneWay);
    const isInOrder = !isOneWay && serial === undefined &&
      metadata.get("id")?.length !== 4;
    const before = isInOrder ? this.#lastInOrder : undefined;

    const answer = async () => {
      try {
        const response = await this.#handler.handle(envelope, {
          client,
          signal: controller.signal,
          handshake,
          isOneWay,
          negateId: negatesIds,
        }).finally(stopTimer);
        await before;
        if (!isOneWay) {
          await this.#writer.write(response, serial);
        }
      } catch (error) {
        // The response cannot be written, so there is nobody to read more for.
        this.#reader.stop(error);
      } finally {
        this.#active.delete(active);
      }
    };
    const active = answer();
    this.#active.set(active, controller);
    if (isInOrder) {
      this.#lastInOrder = active;
    }
    return active;
  }
}
