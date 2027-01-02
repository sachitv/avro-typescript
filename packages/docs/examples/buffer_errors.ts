import {
  createType,
  InMemoryWritableBuffer,
  ReadBufferError,
  WritableTap,
  WriteBufferError,
} from "@sachitv/avro-typescript";

const text = createType("string");
const bytes = new Uint8Array(text.toSyncBuffer("Ada Lovelace"));

// The data ends too early, as after a download that stopped.
try {
  text.fromBytes(bytes.subarray(0, 5));
} catch (error) {
  if (!(error instanceof ReadBufferError)) {
    throw error;
  }
  console.log(error.name, "at", error.offset, "of", error.bufferLength);
}

// The buffer to write to is too small.
try {
  const buffer = new InMemoryWritableBuffer(new ArrayBuffer(4));
  await text.write(new WritableTap(buffer), "Ada Lovelace");
} catch (error) {
  if (!(error instanceof WriteBufferError)) {
    throw error;
  }
  console.log(error.name, "at", error.offset, "of", error.bufferLength);
}
