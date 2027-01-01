import { abortAfter, untilAborted } from "../message_endpoint/abort.ts";
import { FrameAssembler } from "./frame_assembler.ts";
import type { BinaryReadable } from "./transports/transport_helpers.ts";

/** The limits of a {@link MessageReader}. There are none by default. */
export interface MessageReaderOptions {
  /** How many bytes a message can have. */
  maxSize?: number;
  /** How many milliseconds the rest of a message can take, once it has begun. */
  timeout?: number;
}

/** Reads the framed messages of a connection, one after the other. */
export class MessageReader {
  readonly #readable: BinaryReadable;
  readonly #maxSize: number;
  readonly #timeout: number;
  readonly #assembler = new FrameAssembler();
  readonly #messages: Uint8Array[] = [];
  readonly #stop = new AbortController();

  /**
   * Creates a reader.
   * @param readable The connection.
   * @param options The limits.
   */
  constructor(
    readable: BinaryReadable,
    { maxSize = Infinity, timeout = Infinity }: MessageReaderOptions = {},
  ) {
    this.#readable = readable;
    this.#maxSize = maxSize;
    this.#timeout = timeout;
  }

  /** Makes this and all later calls of `next` fail with the reason. */
  stop(reason: unknown): void {
    this.#stop.abort(reason);
  }

  /**
   * Reads the next message.
   * @returns The message, or null when the connection ends.
   * @throws Error when the message is too large, takes too long or does not end,
   * or when the reader is stopped.
   */
  async next(): Promise<Uint8Array | null> {
    let stopTimer: (() => void) | undefined;
    try {
      while (this.#messages.length === 0) {
        if (this.#assembler.pendingSize > 0) {
          stopTimer ??= abortAfter(
            this.#stop,
            this.#timeout,
            () => new Error("The rest of a message did not arrive in time."),
          );
        }
        const chunk = await untilAborted(
          this.#readable.read(),
          this.#stop.signal,
        );
        if (chunk === null) {
          if (this.#assembler.pendingSize > 0) {
            throw new Error("The connection ended in the middle of a message.");
          }
          return null;
        }
        // Not with a spread, as a chunk can have more messages than a function can
        // have arguments.
        for (const message of this.#assembler.push(chunk)) {
          this.#messages.push(message);
        }
        this.#checkSize(this.#assembler.pendingSize);
      }
    } finally {
      stopTimer?.();
    }
    this.#stop.signal.throwIfAborted();
    const message = this.#messages.shift()!;
    this.#checkSize(message.length);
    return message;
  }

  #checkSize(size: number): void {
    if (size > this.#maxSize) {
      throw new Error(
        `message too large: ${size} bytes (max: ${this.#maxSize})`,
      );
    }
  }
}
