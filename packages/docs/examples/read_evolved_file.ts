import { AvroReader, AvroWriter } from "@sachitv/avro-typescript";

const { readable, writable } = new TransformStream<Uint8Array>();
const file = new Response(readable).blob();

const writer = AvroWriter.toStream(writable, {
  schema: {
    type: "record",
    name: "a.User",
    fields: [
      { name: "id", type: "int" },
      { name: "password", type: "string" },
    ],
  },
});
await writer.append({ id: 1, password: "secret" });
await writer.close();

const reader = AvroReader.fromBlob(await file, {
  readerSchema: {
    type: "record",
    name: "b.User",
    fields: [
      { name: "id", type: "long" },
      { name: "active", type: "boolean", default: true },
    ],
  },
  ignoreNamespaces: true,
});
for await (const user of reader.iterRecords()) {
  console.log(user);
}
await reader.close();
