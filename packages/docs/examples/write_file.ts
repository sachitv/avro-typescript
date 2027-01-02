import { AvroReader, AvroWriter } from "@sachitv/avro-typescript";

const { readable, writable } = new TransformStream<Uint8Array>();
const file = new Response(readable).arrayBuffer();

const writer = AvroWriter.toStream(writable, {
  schema: "string",
  codec: "deflate",
  metadata: { application: "example-service" },
});
await writer.append("first");
await writer.flushBlock(); // ends this block
await writer.append("second");
await writer.close();

const reader = AvroReader.fromBuffer(await file);
const { meta } = await reader.getHeader();
for (const [key, value] of meta) {
  console.log(key, new TextDecoder().decode(value));
}
await reader.close();
