const HEADER_SIZE = 4;

/**
 * Incrementally collects framed Avro messages from arbitrary binary chunks.
 * Counterpart to the `frameMessage` function in `framing.ts`, which frames messages for sending.
 */
export class FrameAssembler {
  /** The length of the next frame, which can come in parts. */
  readonly #header = new Uint8Array(HEADER_SIZE);
  #headerSize = 0;
  /** How many bytes of the current frame have not arrived yet. */
  #missing = 0;
  /** The data of the current message. It can have room for more. */
  #data = new Uint8Array(0);
  #size = 0;

  /** Whether a message has begun and is not complete. */
  get isPending(): boolean {
    return this.#headerSize > 0 || this.pendingSize > 0;
  }

  /**
   * How many bytes the message that is not complete has so far, with all of the
   * current frame, also if that has not arrived yet.
   */
  get pendingSize(): number {
    return this.#size + this.#missing;
  }

  /** Pushes a chunk and returns complete messages. They are copies. */
  push(chunk: Uint8Array): Uint8Array[] {
    const output: Uint8Array[] = [];
    let offset = 0;
    while (offset < chunk.length) {
      if (this.#missing > 0) {
        const part = chunk.subarray(offset, offset + this.#missing);
        this.#append(part);
        this.#missing -= part.length;
        offset += part.length;
        continue;
      }
      this.#header[this.#headerSize++] = chunk[offset++];
      if (this.#headerSize === HEADER_SIZE) {
        this.#headerSize = 0;
        this.#missing = new DataView(this.#header.buffer).getUint32(0);
        if (this.#missing === 0) {
          output.push(this.#data.subarray(0, this.#size));
          this.reset();
        }
      }
    }
    return output;
  }

  /** Resets the assembler */
  reset(): void {
    this.#headerSize = 0;
    this.#missing = 0;
    this.#data = new Uint8Array(0);
    this.#size = 0;
  }

  #append(part: Uint8Array): void {
    const size = this.#size + part.length;
    if (size > this.#data.length) {
      // Twice as much, so that a message in many small parts is not copied for
      // each of them. Not as much as the frame says, as that can be a lie.
      const data = new Uint8Array(Math.max(size, 2 * this.#data.length));
      data.set(this.#data.subarray(0, this.#size));
      this.#data = data;
    }
    this.#data.set(part, this.#size);
    this.#size = size;
  }
}
