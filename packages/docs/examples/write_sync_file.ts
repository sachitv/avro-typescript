import {
  SyncAvroReader,
  SyncAvroWriter,
  SyncInMemoryWritableBuffer,
} from "@sachitv/avro-typescript/no-codegen";

// This buffer has a fixed capacity. Use a sink for larger files.
const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1024));
const writer = SyncAvroWriter.toBuffer(buffer, {
  schema: "string",
  codec: "null", // No compression; this also works in browsers.
});
writer.append("first");
writer.append("second");
writer.close(); // Flush pending records before taking the bytes.

const reader = SyncAvroReader.fromBuffer(buffer.getBufferCopy());
try {
  for (const record of reader.iterRecords()) {
    console.log(record);
  }
} finally {
  reader.close();
}
