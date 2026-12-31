import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { inflateRawSync } from "node:zlib";
import {
  AvroWriter,
  type BlockInfo,
  createType,
  InMemoryWritableBuffer,
  SyncAvroWriter,
  SyncInMemoryWritableBuffer,
  SyncReadableTap,
} from "../mod.ts";

// Object Container Files, on a file data block: "A long indicating the count of
// objects in this block. A long indicating the size in bytes of the serialized
// objects in the current block, after any codec is applied. The serialized
// objects. [...] The file's 16-byte sync marker."

const SCHEMA = {
  type: "record",
  name: "Entry",
  fields: [
    { name: "text", type: "string" },
    { name: "indexOffset", type: "long" },
  ],
};
const TYPE = createType(SCHEMA);
const SYNC_MARKER = Uint8Array.from({ length: 16 }, (_, i) => i);

type Entry = { text: string; indexOffset: bigint };

/** The blocks of the file: two with data, an index, and a footer. */
const DATA = [["a", "b"], ["c"]];

const data = (text: string): Entry => ({ text, indexOffset: 0n });
const index = (blocks: BlockInfo[]): Entry =>
  data(blocks.map((block) => block.offset).join());
const footer = (indexBlock: BlockInfo): Entry => ({
  text: "footer",
  indexOffset: BigInt(indexBlock.offset),
});

interface WrittenFile {
  bytes: ArrayBuffer;
  blocks: BlockInfo[];
}

async function writeAsync(codec: string): Promise<WrittenFile> {
  const blocks: BlockInfo[] = [];
  const target = new InMemoryWritableBuffer(new ArrayBuffer(4096));
  const writer = AvroWriter.toBuffer(target, {
    schema: SCHEMA,
    codec,
    syncMarker: SYNC_MARKER,
    onBlock: (block) => blocks.push(block),
  });
  for (const texts of DATA) {
    for (const text of texts) {
      await writer.append(data(text));
    }
    await writer.flushBlock();
  }
  await writer.append(index(blocks));
  await writer.flushBlock();
  await writer.append(footer(blocks[2]));
  await writer.close();
  return { bytes: target.getBufferCopy(), blocks };
}

function writeSync(codec: string): WrittenFile {
  const blocks: BlockInfo[] = [];
  const target = new SyncInMemoryWritableBuffer(new ArrayBuffer(4096));
  const writer = SyncAvroWriter.toBuffer(target, {
    schema: SCHEMA,
    codec,
    syncMarker: SYNC_MARKER,
    onBlock: (block) => blocks.push(block),
  });
  for (const texts of DATA) {
    for (const text of texts) {
      writer.append(data(text));
    }
    writer.flushBlock();
  }
  writer.append(index(blocks));
  writer.flushBlock();
  writer.append(footer(blocks[2]));
  writer.close();
  return { bytes: target.getBufferCopy(), blocks };
}

/** Reads one block with the public API, given only where it is. */
function readBlock(
  file: ArrayBuffer,
  { offset, end }: { offset: number; end: number },
  codec: string,
): Entry[] {
  const block = new SyncReadableTap(file.slice(offset, end));
  const count = Number(block.readLong());
  const stored = block.readBytes();
  assertEquals(block.readFixed(16), SYNC_MARKER);
  assertEquals(block.getPos(), end - offset);

  const records = codec === "deflate"
    ? new Uint8Array(inflateRawSync(stored))
    : stored.slice();
  const tap = new SyncReadableTap(records.buffer as ArrayBuffer);
  return Array.from({ length: count }, () => TYPE.readSync(tap) as Entry);
}

const WRITERS: Record<string, (codec: string) => Promise<WrittenFile>> = {
  AvroWriter: writeAsync,
  SyncAvroWriter: async (codec) => await writeSync(codec),
};

for (const [name, write] of Object.entries(WRITERS)) {
  for (const codec of ["null", "deflate"]) {
    describe(`The blocks that ${name} reports (codec ${codec})`, () => {
      it("can each be read on their own", async () => {
        const { bytes, blocks } = await write(codec);
        const texts = blocks.slice(0, 2).map((block) =>
          readBlock(bytes, block, codec).map((entry) => entry.text)
        );
        assertEquals(texts, DATA);
      });

      it("lead from the footer to the index and to the data", async () => {
        const { bytes, blocks } = await write(codec);
        const [{ indexOffset }] = readBlock(bytes, blocks[3], codec);
        const [{ text }] = readBlock(
          bytes,
          { offset: Number(indexOffset), end: blocks[3].offset },
          codec,
        );
        assertEquals(text, `${blocks[0].offset},${blocks[1].offset}`);
      });

      it("end where the file ends", async () => {
        const { bytes, blocks } = await write(codec);
        assertEquals(blocks[3].end, bytes.byteLength);
      });
    });
  }
}

describe("The blocks that both writers report", () => {
  it("are the same", async () => {
    assertEquals(writeSync("null").blocks, (await writeAsync("null")).blocks);
  });
});
