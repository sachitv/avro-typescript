import { AvroWriter, type BlockInfo } from "@sachitv/avro-typescript";

const blocks: BlockInfo[] = [];
const writer = AvroWriter.toStream(new WritableStream(), {
  schema: "string",
  onBlock: (block) => blocks.push(block),
});
await writer.append("first");
await writer.flushBlock();
await writer.append("second");
await writer.append("third");
await writer.close();

for (const { offset, end, count } of blocks) {
  console.log(`bytes ${offset} to ${end}: ${count} records`);
}
