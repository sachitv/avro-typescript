// Example: adapt a decrypted stream into Avro's tap API using stream adapters.
import { ReadableTap } from "../src/serialization/tap.ts";
import { StreamChunkSource } from "../src/serialization/streams/stream_chunk_source.ts";
import { ChunkSourceBuffer } from "../src/serialization/streams/chunk_source_buffer.ts";

/**
 * This demo shows how to take an encrypted ReadableStream, decrypt it chunk by
 * chunk, and then feed it into Avro's ReadableTap via `ChunkSourceBuffer`.
 */
const XOR_KEY = 0x5a;

// Pretend this is Avro binary data that was produced elsewhere.
const plaintext = new Uint8Array([0x06, 0x66, 0x6f, 0x6f]);

function xor(data: Uint8Array): Uint8Array {
  return data.map((byte) => byte ^ XOR_KEY);
}

const encryptedChunks = [xor(plaintext.slice(0, 2)), xor(plaintext.slice(2))];

const encryptedStream = new ReadableStream<Uint8Array>({
  start(controller) {
    for (const chunk of encryptedChunks) {
      controller.enqueue(chunk);
    }
    controller.close();
  },
});

const decryptor = new TransformStream<Uint8Array, Uint8Array>({
  transform(chunk, controller) {
    controller.enqueue(xor(chunk));
  },
});

const decryptedStream = encryptedStream.pipeThrough(decryptor);

const source = new StreamChunkSource(decryptedStream);
const adapter = new ChunkSourceBuffer(source);
const tap = new ReadableTap(adapter);

const decodedString = await tap.readString();
console.log(`Decoded string: ${decodedString}`);

await source.close();
