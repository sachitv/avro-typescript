import { AvroReader, AvroWriter } from "@sachitv/avro-typescript";

const path = await Deno.makeTempFile({ suffix: ".avro" });

const output = await Deno.open(path, { write: true });
const writer = AvroWriter.toStream(output.writable, {
  schema: "string",
  codec: "deflate",
});
await writer.append("hello");
await writer.close(); // closes the file too

const input = await Deno.open(path);
const reader = AvroReader.fromStream(input.readable);
for await (const record of reader.iterRecords()) {
  console.log(record);
}
await reader.close();

await Deno.remove(path);
