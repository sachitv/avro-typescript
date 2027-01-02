import { AvroReader, AvroWriter } from "@sachitv/avro-typescript";

// Any WritableStream works: a file, an upload, or this one in memory.
const { readable, writable } = new TransformStream<Uint8Array>();
const file = new Response(readable).arrayBuffer();

const writer = AvroWriter.toStream(writable, {
  schema: {
    type: "record",
    name: "Reading",
    fields: [
      { name: "station", type: "string" },
      { name: "celsius", type: "double" },
    ],
  },
  codec: "deflate",
});
await writer.append({ station: "SFO", celsius: 14.5 });
await writer.append({ station: "BOM", celsius: 31 });
await writer.close();

const reader = AvroReader.fromBuffer(await file);
for await (const record of reader.iterRecords()) {
  console.log(record);
}
await reader.close();
