import { type IReadableBuffer, ReadableTap } from "@sachitv/avro-typescript";

/** Reads from a Blob, and counts how often. */
class CountingBuffer implements IReadableBuffer {
  reads = 0;
  #blob: Blob;

  constructor(blob: Blob) {
    this.#blob = blob;
  }

  async read(offset: number, size: number): Promise<Uint8Array> {
    if (offset + size > this.#blob.size) {
      throw new RangeError("Read past the end");
    }
    this.reads++;
    const part = this.#blob.slice(offset, offset + size);
    return new Uint8Array(await part.arrayBuffer());
  }

  canReadMore(offset: number): Promise<boolean> {
    return Promise.resolve(offset < this.#blob.size);
  }
}

const buffer = new CountingBuffer(
  new Blob([new Uint8Array([6, 102, 111, 111])]),
);
const tap = new ReadableTap(buffer);

console.log(await tap.readString());
console.log(buffer.reads > 0);
