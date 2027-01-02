import {
  BlobReadableBuffer,
  type IReadableBuffer,
  ReadableTap,
} from "@sachitv/avro-typescript";

/** Reads from a Blob, and counts how often. */
class CountingBuffer implements IReadableBuffer {
  reads = 0;
  #source: BlobReadableBuffer;

  constructor(blob: Blob) {
    this.#source = new BlobReadableBuffer(blob);
  }

  read(offset: number, size: number): Promise<Readonly<Uint8Array>> {
    this.reads++;
    return this.#source.read(offset, size);
  }

  canReadMore(offset: number): Promise<boolean> {
    return this.#source.canReadMore(offset);
  }
}

const blob = new Blob([new Uint8Array([6, 102, 111, 111])]);
const buffer = new CountingBuffer(blob);
const tap = new ReadableTap(buffer);

console.log(await tap.readString());
console.log(buffer.reads > 0);
console.log(await new ReadableTap(buffer, blob.size + 1).isValid());
