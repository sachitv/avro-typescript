import type { FramedMessage, MessageAssembler } from "./connection_framing.ts";
import { MessageBuffer } from "./message_buffer.ts";

/** The serial of a message, and how many frames it has. */
const MESSAGE_HEADER_SIZE = 8;
/** The length of a frame. */
const FRAME_HEADER_SIZE = 4;

/**
 * Frames a message as Java's `NettyTransceiver` and avsc do, with one frame.
 * @param message The message.
 * @param serial The number of the request, which its response has to repeat.
 * @returns The bytes to send.
 */
export function frameNettyMessage(
  message: Uint8Array,
  serial: number,
): Uint8Array {
  const headerSize = MESSAGE_HEADER_SIZE + FRAME_HEADER_SIZE;
  const framed = new Uint8Array(headerSize + message.length);
  const view = new DataView(framed.buffer);
  view.setInt32(0, serial);
  view.setInt32(4, 1);
  view.setInt32(8, message.length);
  framed.set(message, headerSize);
  return framed;
}

/** Collects messages with the framing of {@link frameNettyMessage}. */
export class NettyAssembler implements MessageAssembler {
  /** Has the header of the message, or that of a frame. It can come in parts. */
  readonly #header = new Uint8Array(MESSAGE_HEADER_SIZE);
  readonly #view = new DataView(this.#header.buffer);
  #headerSize = 0;
  /** Undefined if no message has begun, or only a part of its header is here. */
  #serial: number | undefined;
  /** How many frames come after the current one. */
  #frames = 0;
  /** How many bytes of the current frame have not arrived yet. */
  #missing = 0;
  readonly #data = new MessageBuffer();

  /** Whether a message has begun and is not complete. */
  get isPending(): boolean {
    return this.#headerSize > 0 || this.#serial !== undefined;
  }

  /**
   * How many bytes the message that is not complete has so far, with all of the
   * current frame, also if that has not arrived yet.
   */
  get pendingSize(): number {
    return this.#data.size + this.#missing;
  }

  /**
   * Pushes a chunk and returns complete messages. They are copies.
   * @throws Error when a count or a length is negative.
   */
  push(chunk: Uint8Array): FramedMessage[] {
    const output: FramedMessage[] = [];
    let offset = 0;
    while (offset < chunk.length) {
      if (this.#missing > 0) {
        const part = chunk.subarray(offset, offset + this.#missing);
        this.#data.append(part);
        this.#missing -= part.length;
        offset += part.length;
      } else {
        this.#header[this.#headerSize++] = chunk[offset++];
        this.#readHeader();
      }
      if (
        this.#serial !== undefined && this.#frames === 0 && this.#missing === 0
      ) {
        output.push({ payload: this.#data.take(), serial: this.#serial });
        this.#serial = undefined;
      }
    }
    return output;
  }

  /** Uses the header, if it is complete. */
  #readHeader(): void {
    if (this.#serial === undefined) {
      if (this.#headerSize === MESSAGE_HEADER_SIZE) {
        this.#headerSize = 0;
        this.#frames = this.#readSize(4);
        this.#serial = this.#view.getInt32(0);
      }
    } else if (this.#headerSize === FRAME_HEADER_SIZE) {
      this.#headerSize = 0;
      this.#missing = this.#readSize(0);
      this.#frames--;
    }
  }

  #readSize(offset: number): number {
    const size = this.#view.getInt32(offset);
    if (size < 0) {
      throw new Error(`The framing has a negative size: ${size}.`);
    }
    return size;
  }
}
