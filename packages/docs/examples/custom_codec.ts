import {
  AvroReader,
  AvroWriter,
  type Decoder,
  type Encoder,
} from "@sachitv/avro-typescript";

async function pipe(
  data: Uint8Array,
  through: CompressionStream | DecompressionStream,
): Promise<Uint8Array> {
  const stream = new Blob([new Uint8Array(data)]).stream().pipeThrough(through);
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

const encoder: Encoder = {
  encode: (data) => pipe(data, new CompressionStream("gzip")),
};
const decoder: Decoder = {
  decode: (data) => pipe(data, new DecompressionStream("gzip")),
};

const { readable, writable } = new TransformStream<Uint8Array>();
const file = new Response(readable).arrayBuffer();

// Only readers that know the name "x-gzip" can read this file.
const writer = AvroWriter.toStream(writable, {
  schema: "string",
  codec: "x-gzip",
  encoders: { "x-gzip": encoder },
});
await writer.append("hello");
await writer.close();

const reader = AvroReader.fromBuffer(await file, {
  decoders: { "x-gzip": decoder },
});
for await (const record of reader.iterRecords()) {
  console.log(record);
}
await reader.close();
