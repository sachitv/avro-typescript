/** Collects the data of a message that arrives in parts. */
export class MessageBuffer {
  /** It can have room for more. */
  #data = new Uint8Array(0);
  #size = 0;

  /** How many bytes it has. */
  get size(): number {
    return this.#size;
  }

  /**
   * Adds a copy of a part.
   * @param part The next bytes of the message.
   */
  append(part: Uint8Array): void {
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

  /** Returns the message, and starts with an empty one. */
  take(): Uint8Array {
    const message = this.#data.subarray(0, this.#size);
    this.#data = new Uint8Array(0);
    this.#size = 0;
    return message;
  }
}
