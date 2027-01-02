import { withTimeLimit } from "../message_endpoint/abort.ts";
import {
  type ConnectionFraming,
  getConnectionFraming,
} from "./connection_framing.ts";
import type { BinaryWritable } from "./transports/transport_helpers.ts";

/** Writes framed messages to a connection, one after the other. */
export class MessageWriter {
  readonly #writable: BinaryWritable;
  readonly #frameSize: number;
  readonly #timeout: number;
  readonly #framing: ConnectionFraming;
  #last: Promise<void> = Promise.resolve();

  /**
   * Creates a writer.
   * @param writable The connection.
   * @param frameSize The size of the largest frame.
   * @param timeout How many milliseconds it can take to write a message. There is
   * no limit by default.
   * @param framing How messages are separated. Defaults to the framing of the
   * specification.
   */
  constructor(
    writable: BinaryWritable,
    frameSize: number,
    timeout = Infinity,
    framing: ConnectionFraming = getConnectionFraming({}),
  ) {
    this.#writable = writable;
    this.#frameSize = frameSize;
    this.#timeout = timeout;
    this.#framing = framing;
  }

  /**
   * Writes a message after those of earlier calls. When one cannot be written,
   * the later ones fail too, as the connection is then broken.
   * @param message The message.
   * @param serial The serial of the request, for a framing that has it.
   */
  write(message: Uint8Array, serial = 0): Promise<void> {
    const framed = this.#framing.frame(message, this.#frameSize, serial);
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
