import { frameMessage } from "../protocol/wire_format/framing.ts";
import { encodeHandshakeResponse } from "../protocol/wire_format/handshake.ts";
import { decodeCallRequestEnvelope } from "../protocol/wire_format/messages.ts";
import { toArrayBuffer } from "../protocol/protocol_helpers.ts";
import type {
  BinaryDuplexLike,
  BinaryReadable,
  BinaryWritable,
} from "../protocol/transports/transport_helpers.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { abandon, abortAfter, untilAborted, withTimeLimit } from "./abort.ts";
import { MessageEndpoint } from "./base.ts";
import { RequestHandler } from "./request_handler.ts";
import type {
  CallRequestEnvelopeDecoder,
  MessageTransportOptions,
  ProtocolFactory,
  ProtocolLike,
} from "../definitions/protocol_definitions.ts";
import { requireStandardFraming } from "../protocol/connection_framing.ts";
import { FrameAssembler } from "../protocol/frame_assembler.ts";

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
  #requestDecoder: CallRequestEnvelopeDecoder;
  #runPromise: Promise<void>;
  #handler: RequestHandler;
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
    requireStandardFraming(opts);
    this.#transport = transport;
    this.#handler = new RequestHandler(
      this,
      opts,
      protocolFactory,
      (error) => this.dispatchError(error),
    );
    this.#requestDecoder = opts.requestDecoder ?? decodeCallRequestEnvelope;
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
    const timeout = new AbortController();
    const stopTimer = abortAfter(
      timeout,
      this.#requestTimeout,
      () => new Error("request timeout"),
    );
    try {
      const request = await this.#readRequest(duplex.readable, timeout.signal);
      const response = await this.#handleRequest(request, timeout.signal);
      await this.#respond(response, duplex.writable);
      // There can be more data, which nobody reads.
      abandon({ readable: duplex.readable, writable: {} }, undefined);
    } catch (err) {
      this.dispatchError(err);
      // Not awaited, as a client that is gone can also make this take forever.
      abandon({
        readable: duplex.readable,
        // Closing instead of aborting tells the client that nothing will come.
        writable: { abort: () => duplex.writable.close() },
      }, err);
    } finally {
      stopTimer();
      this.destroy();
    }
  }

  async #readRequest(
    readable: BinaryReadable,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const assembler = new FrameAssembler();
    let totalSize = 0;
    while (true) {
      const chunk = await untilAborted(readable.read(), signal);
      if (chunk === null) {
        throw new Error("no request payload");
      }

      // Security: check size limit to prevent DoS
      totalSize += chunk.length;
      if (totalSize > this.#maxRequestSize) {
        throw new Error(
          `request too large: ${totalSize} bytes (max: ${this.#maxRequestSize})`,
        );
      }

      const [message] = assembler.push(chunk);
      if (message) {
        return message;
      }
    }
  }

  async #handleRequest(
    payload: Uint8Array,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const envelope = await this.#requestDecoder(
      toArrayBuffer(payload),
      { expectHandshake: true },
    );
    if (!envelope.handshake) {
      throw new Error("missing handshake request");
    }
    const { client, response } = this.#handler.negotiate(envelope.handshake);
    this.dispatchHandshake(envelope.handshake, response);
    if (response.match === "NONE") {
      // The client has to send the request again, so it must not be handled.
      return await encodeHandshakeResponse(response);
    }
    return await this.#handler.handle(envelope, {
      client,
      signal,
      handshake: response,
    });
  }

  /** Writes the response, and closes the transport. */
  async #respond(
    payload: Uint8Array,
    writable: BinaryWritable,
  ): Promise<void> {
    const respond = async () => {
      await writable.write(
        frameMessage(payload, { frameSize: this.frameSize }),
      );
      await writable.close();
    };
    await withTimeLimit(
      respond(),
      this.#requestTimeout,
      () => new Error("The client did not take the response in time."),
    );
  }
}
