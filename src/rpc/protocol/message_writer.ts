import { withTimeLimit } from "../message_endpoint/abort.ts";
import type { BinaryWritable } from "./transports/transport_helpers.ts";
import { frameMessage } from "./wire_format/framing.ts";

/** Writes framed messages to a connection, one after the other. */
export class MessageWriter {
  readonly #writable: BinaryWritable;
  readonly #frameSize: number;
  readonly #timeout: number;
  #last: Promise<void> = Promise.resolve();

  /**
   * Creates a writer.
   * @param writable The connection.
   * @param frameSize The size of the largest frame.
   * @param timeout How many milliseconds it can take to write a message. There is
   * no limit by default.
   */
  constructor(writable: BinaryWritable, frameSize: number, timeout = Infinity) {
    this.#writable = writable;
    this.#frameSize = frameSize;
    this.#timeout = timeout;
  }

  /**
   * Writes a message after those of earlier calls. When one cannot be written,
   * the later ones fail too, as the connection is then broken.
   */
  write(message: Uint8Array): Promise<void> {
    const framed = frameMessage(message, { frameSize: this.#frameSize });
    this.#last = this.#last.then(() =>
      withTimeLimit(
        this.#writable.write(framed),
        this.#timeout,
        () => new Error("The other end did not take a message in time."),
      )
    );
    return this.#last;
  }
}
