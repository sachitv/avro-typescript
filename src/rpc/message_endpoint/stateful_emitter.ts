import type { Message } from "../definitions/message_definition.ts";
import type {
  CallOptions,
  MessageTransportOptions,
  ProtocolFactory,
  ProtocolLike,
} from "../definitions/protocol_definitions.ts";
import {
  type ConnectionFraming,
  getConnectionFraming,
} from "../protocol/connection_framing.ts";
import { MessageReader } from "../protocol/message_reader.ts";
import { MessageWriter } from "../protocol/message_writer.ts";
import { metadataWithId, toArrayBuffer } from "../protocol/protocol_helpers.ts";
import {
  type BinaryDuplex,
  type BinaryDuplexLike,
  toBinaryDuplex,
} from "../protocol/transports/transport_helpers.ts";
import { readHandshakeResponseFromTap } from "../protocol/wire_format/handshake.ts";
import {
  type CallResponseEnvelope,
  decodeCallResponseEnvelope,
  encodeCallRequest,
} from "../protocol/wire_format/messages.ts";
import { toRequiredMetadataMap } from "../protocol/wire_format/metadata.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { abandon, untilAborted } from "./abort.ts";
import { MessageEmitter } from "./emitter.ts";
import { PING, readResponsePayload, type RequestContent } from "./helpers.ts";
import { PendingCalls } from "./pending_calls.ts";

/**
 * A response without metadata, error or value. Apache's Java server responds to
 * a ping with an empty message instead, once the handshake is done.
 */
const PING_RESPONSE = new Uint8Array(2);

/**
 * Emitter that uses one connection for all its calls, which can overlap.
 *
 * It does the handshake once, with a request without a message. After that, a
 * one-way message has no response.
 */
export class StatefulEmitter extends MessageEmitter {
  readonly #duplex: BinaryDuplex;
  readonly #framing: ConnectionFraming;
  readonly #reader: MessageReader;
  readonly #writer: MessageWriter;
  readonly #calls: PendingCalls;
  /** Gives the hash of the server's protocol, once the handshake is done. */
  readonly #connected: Promise<Uint8Array>;
  /**
   * Takes the response of each request by its id, in the order of the requests.
   * Includes calls that were stopped, as their responses still arrive.
   */
  readonly #waiting = new Map<
    number,
    {
      signal: AbortSignal;
      isPing: boolean;
      resolve: (response: CallResponseEnvelope) => void;
    }
  >();
  /** The calls that have their response, and only have to read it. */
  readonly #answered = new WeakSet<AbortSignal>();
  #nextId = 1;
  #closeReason: unknown;

  /**
   * Creates an emitter, and starts the handshake.
   * @param protocol The Avro protocol.
   * @param transport The connection.
   * @param opts Transport options.
   * @param protocolFactory Creates the protocol that the server sends.
   */
  constructor(
    protocol: ProtocolLike,
    transport: BinaryDuplexLike,
    opts: MessageTransportOptions,
    protocolFactory: ProtocolFactory,
  ) {
    super(protocol, opts, protocolFactory);
    this.#duplex = toBinaryDuplex(transport);
    this.#framing = getConnectionFraming(opts);
    this.#reader = new MessageReader(this.#duplex.readable, {
      framing: this.#framing,
    });
    this.#writer = new MessageWriter(
      this.#duplex.writable,
      this.frameSize,
      undefined,
      this.#framing,
    );
    this.#calls = new PendingCalls(opts.requestTimeout ?? Infinity);
    this.#connected = this.#connect();
    this.#run();
  }

  /**
   * Destroys the emitter and closes the connection. Calls that are not done fail.
   */
  override destroy(): void {
    const reason = new Error("emitter destroyed");
    this.#close(reason);
    this.#calls.abort(reason);
  }

  /**
   * Sends an RPC message and waits for the response.
   * @param message The message to send.
   * @param request The request data.
   * @param options Metadata for the request, and ways to stop the call.
   * @returns Promise resolving to the response. For a one-way message it resolves
   * to undefined when the message is written.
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
    return await this.#request(content, {
      ...options,
      isOneWay: message.oneWay,
      read: async (envelope, serverHash) => {
        options.onMetadata?.(envelope.metadata);
        const resolvers = this.getResponseResolvers(serverHash, message);
        return await readResponsePayload(envelope, message, resolvers);
      },
    });
  }

  /** Checks that the server still answers on this connection. */
  override async ping(
    { signal }: Pick<CallOptions, "signal"> = {},
  ): Promise<void> {
    // An error is an answer too.
    await this.#request(PING, { signal, read: () => Promise.resolve() });
  }

  /** Waits for the calls that are not done. */
  protected override waitForCalls(): Promise<void> {
    return this.#calls.waitUntilEmpty();
  }

  /** Sends a request, and reads its response unless it is one-way. */
  async #request(
    content: RequestContent,
    { metadata: init, signal: callerSignal, isOneWay = false, read }:
      & Pick<CallOptions, "metadata" | "signal">
      & {
        isOneWay?: boolean;
        read: (
          envelope: CallResponseEnvelope,
          serverHash: Uint8Array,
        ) => Promise<unknown>;
      },
  ): Promise<unknown> {
    if (this.destroyed) {
      throw this.#closeReason;
    }
    this.assertOpen();
    return await this.#calls.run(callerSignal, async (signal) => {
      // Before waiting, as it can change in the meantime.
      const metadata = toRequiredMetadataMap(init);
      const serverHash = await untilAborted(this.#connected, signal);
      const hasSerials = this.#framing.maxSerial !== undefined;
      let id = hasSerials ? 0 : this.#takeId();
      const encoded = await encodeCallRequest({
        metadata: hasSerials ? metadata : metadataWithId(id, metadata),
        ...content,
      });
      signal.throwIfAborted();
      if (hasSerials) {
        // Right before it is used, so that no other call can take the same.
        id = this.#takeId();
      }
      if (isOneWay) {
        await untilAborted(this.#write(encoded, id), signal);
        return undefined;
      }
      // Added right before writing, so that the order is that of the requests.
      const response = new Promise<CallResponseEnvelope>((resolve) =>
        this.#waiting.set(id, { signal, isPing: content === PING, resolve })
      );
      this.#write(encoded, id);
      const envelope = await untilAborted(response, signal);
      return await read(envelope, serverHash);
    });
  }

  /** Writes a message. If that fails, the connection is of no use any more. */
  async #write(message: Uint8Array, id: number): Promise<void> {
    try {
      await this.#writer.write(message, id);
    } catch (error) {
      this.#fail(error);
    }
  }

  /** Returns an id that no call without a response has. */
  #takeId(): number {
    // In the metadata it is sent as an int.
    const { maxSerial: max = 2 ** 31 - 1 } = this.#framing;
    if (this.#waiting.size >= max) {
      // Calls that were stopped count too, as their responses can still come.
      throw new Error(
        `The connection has ${max} calls without a response. Use another one.`,
      );
    }
    let id;
    do {
      id = this.#nextId;
      this.#nextId = id % max + 1;
    } while (this.#waiting.has(id));
    return id;
  }

  async #connect(): Promise<Uint8Array> {
    let omitProtocol = true;
    while (true) {
      const request = this.buildHandshakeRequest(omitProtocol);
      const id = this.#takeId();
      await this.#writer.write(
        await encodeCallRequest({
          handshake: request,
          metadata: this.#framing.maxSerial ? null : metadataWithId(id),
          ...PING,
        }),
        id,
      );
      const response = await this.#reader.next();
      if (!response) {
        throw new Error("The connection was closed during the handshake.");
      }
      // What follows the handshake is not read. Some servers send nothing, and
      // some an error, because they do not know a message without a name.
      const { retry, serverHash } = this.finalizeHandshake(
        request,
        await readHandshakeResponseFromTap(
          new ReadableTap(toArrayBuffer(response.payload)),
        ),
      );
      if (!retry) {
        return serverHash;
      }
      omitProtocol = false;
    }
  }

  async #run(): Promise<void> {
    try {
      await this.#connected;
      let response;
      while ((response = await this.#reader.next())) {
        const { payload, serial } = response;
        this.#receive(
          await decodeCallResponseEnvelope(
            toArrayBuffer(
              payload.length === 0 && this.#isForPing(serial)
                ? PING_RESPONSE
                : payload,
            ),
            { expectHandshake: false },
          ),
          serial,
        );
      }
      this.#close(new Error("The server closed the connection."));
    } catch (error) {
      this.#fail(error);
    }
  }

  /** Whether an empty response is for a ping. Without a serial it is in order. */
  #isForPing(serial?: number): boolean {
    const id = serial ?? this.#waiting.keys().next().value;
    return this.#waiting.get(id!)?.isPing ?? false;
  }

  #receive(envelope: CallResponseEnvelope, serial?: number): void {
    const id = serial ?? this.#findId(envelope);
    const call = this.#waiting.get(id!);
    if (call) {
      this.#waiting.delete(id!);
      this.#answered.add(call.signal);
      call.resolve(envelope);
    }
  }

  /** Returns the id of the call that a response without a serial is for. */
  #findId({ metadata }: CallResponseEnvelope): number | undefined {
    const sent = metadata.get("id");
    // A server that does not send the id back responds in order. Apache's
    // avro-js sends its negative. Ours are always positive.
    return sent?.length === 4
      ? Math.abs(new DataView(sent.buffer, sent.byteOffset).getInt32(0))
      : this.#waiting.keys().next().value;
  }

  /** Closes the emitter because of an error, unless it is closed already. */
  #fail(error: unknown): void {
    if (!this.destroyed) {
      this.dispatchError(error);
    }
    this.#close(error);
  }

  /** Ends the connection, and all calls that do not have their response yet. */
  #close(reason: unknown): void {
    if (this.destroyed) {
      return;
    }
    this.#closeReason = reason;
    this.markDestroyed(this.#calls.abort(reason, this.#answered));
    this.#waiting.clear();
    this.#reader.stop(reason);
    abandon({
      readable: this.#duplex.readable,
      writable: { abort: () => this.#duplex.writable.close() },
    }, reason);
  }
}
