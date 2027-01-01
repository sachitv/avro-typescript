import { assert, assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../avro_reader.ts";
import { SyncAvroReader } from "../avro_reader_sync.ts";
import { AvroWriter } from "../avro_writer.ts";
import { SyncAvroWriter } from "../avro_writer_sync.ts";
import { AvroFileParser } from "../serialization/avro_file_parser.ts";
import { SyncAvroFileParser } from "../serialization/avro_file_parser_sync.ts";
import { InvalidBlockError, SyncMismatchError } from "../mod.ts";

const SYNC_MARKER_SIZE = 16;
const DONE = { value: undefined, done: true };

/** A file with the ints 1 and 2 in one block, whose count is at `offset`. */
function createFile(): { bytes: Uint8Array<ArrayBuffer>; offset: number } {
  const chunks: Uint8Array[] = [];
  const writer = SyncAvroWriter.toStream({
    writeBytes: (chunk) => void chunks.push(chunk.slice()),
    writeBytesFrom: (chunk, offset, length) =>
      void chunks.push(chunk.slice(offset, offset + length)),
    close: () => {},
  }, { schema: "int" });
  writer.append(1);
  writer.append(2);
  writer.close();
  const bytes = new Uint8Array(chunks.flatMap((chunk) => [...chunk]));
  // The count, the size and one byte for each of the ints.
  return { bytes, offset: bytes.length - SYNC_MARKER_SIZE - 4 };
}

describe("records of a file", () => {
  it("names the block that has data left over", async () => {
    const { bytes, offset } = createFile();
    bytes[offset] = 2; // One record and not two, as a varint.
    const errors = [
      await assertRejects(
        () => Array.fromAsync(AvroReader.fromBuffer(bytes).iterRecords()),
        InvalidBlockError,
      ),
      assertThrows(
        () => [...SyncAvroReader.fromBuffer(bytes).iterRecords()],
        InvalidBlockError,
      ),
    ];
    for (const error of errors) {
      assertEquals(error.blockOffset, offset);
      assert(error.message.includes(`offset ${offset}`), error.message);
    }
  });

  it("are done after an error when a parser reads them", async () => {
    const { bytes } = createFile();
    bytes[bytes.length - 1]! ^= 1;
    const records = new AvroFileParser(bytes).iterRecords();
    await assertRejects(
      () => Array.fromAsync({ [Symbol.asyncIterator]: () => records }),
      SyncMismatchError,
    );
    assertEquals(await records.next(), DONE);

    const syncRecords = new SyncAvroFileParser(bytes).iterRecords();
    assertThrows(() => [...syncRecords], SyncMismatchError);
    assertEquals(syncRecords.next(), DONE as IteratorResult<unknown>);
  });

  it("are written once they are as large as a block", async () => {
    const counts: number[] = [];
    const onBlock = ({ count }: { count: number }) => void counts.push(count);
    const options = { schema: "int", blockSize: 2, onBlock } as const;
    const writer = AvroWriter.toStream(new WritableStream(), options);
    await writer.append(1);
    assertEquals(counts, []);
    await writer.append(2);
    assertEquals(counts, [2]);
    await writer.close();

    counts.length = 0;
    const syncWriter = SyncAvroWriter.toStream({
      writeBytes: () => {},
      writeBytesFrom: () => {},
      close: () => {},
    }, options);
    syncWriter.append(1);
    assertEquals(counts, []);
    syncWriter.append(2);
    assertEquals(counts, [2]);
    syncWriter.close();
  });

  it("are refused through the promise of append()", async () => {
    const writer = AvroWriter.toStream(new WritableStream(), { schema: "int" });
    const appended = writer.append("not an int");
    await assertRejects(() => appended, Error, "does not conform");
    await writer.close();
  });
});
