// Example: decode an encrypted stream and re-encrypt via writable tap roundtrip.
import { ReadableTap, WritableTap } from "../src/serialization/tap.ts";
import { StreamChunkSource } from "../src/serialization/streams/stream_chunk_source.ts";
import { ChunkSourceBuffer } from "../src/serialization/streams/chunk_source_buffer.ts";
import { StreamChunkSink } from "../src/serialization/streams/stream_chunk_sink.ts";
import { ChunkSinkBuffer } from "../src/serialization/streams/chunk_sink_buffer.ts";

const XOR_KEY = 0x5a;

function xorBytes(data: Uint8Array): Uint8Array {
  return data.map((byte) => byte ^ XOR_KEY);
}

const plaintext = new Uint8Array([0x06, 0x66, 0x6f, 0x6f]);

const encryptedInputChunks = [
  xorBytes(plaintext.slice(0, 2)),
  xorBytes(plaintext.slice(2)),
];

const encryptedInputStream = new ReadableStream<Uint8Array>({
  start(controller) {
    for (const chunk of encryptedInputChunks) {
      controller.enqueue(chunk);
    }
    controller.close();
  },
});

const decryptTransform = new TransformStream<Uint8Array, Uint8Array>({
  transform(chunk, controller) {
    controller.enqueue(xorBytes(chunk));
  },
});

const decryptedStream = encryptedInputStream.pipeThrough(decryptTransform);
const source = new StreamChunkSource(decryptedStream);
const readableAdapter = new ChunkSourceBuffer(source);
const readerTap = new ReadableTap(readableAdapter);
const decodedString = await readerTap.readString();
console.log(`Decoded from encrypted input: ${decodedString}`);

const encryptTransform = new TransformStream<Uint8Array, Uint8Array>({
  transform(chunk, controller) {
    controller.enqueue(xorBytes(chunk));
  },
});

const capturedCiphertext: Uint8Array[] = [];
const ciphertextSink = new WritableStream<Uint8Array>({
  write(chunk) {
    capturedCiphertext.push(chunk.slice());
  },
});
const piping = encryptTransform.readable.pipeTo(ciphertextSink);

const sink = new StreamChunkSink(
  encryptTransform.writable,
);
const writableAdapter = new ChunkSinkBuffer(sink);
const writerTap = new WritableTap(writableAdapter);

if (decodedString !== undefined) {
  await writerTap.writeString(decodedString);
}

await sink.close();
await piping;
console.log("Encrypted output chunks:", capturedCiphertext);
