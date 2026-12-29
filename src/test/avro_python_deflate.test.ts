import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader, SyncAvroReader } from "../mod.ts";

// Required Codecs: "The "deflate" codec writes the data block using the deflate
// algorithm as specified in RFC 1951".
//
// It says nothing about bytes after that data. Apache Avro's Python library
// writes `zlib.compress(data)[2:-1]`, which leaves three bytes there. Ignoring
// them is tolerance for the files that exist, not a rule of the specification.

const FILE = await Deno.readFile("test-data/python-deflate.avro");
const RECORDS = ["hello hello hello hello"];

/** The bytes of data in the one block of the file. */
const BLOCK_BYTES = 13;

/** The file with its block cut short by `count` bytes. */
function cutBlock(count: number): Uint8Array {
  const marker = FILE.subarray(FILE.length - 16);
  const data = FILE.length - 16 - BLOCK_BYTES;
  return Uint8Array.of(
    ...FILE.subarray(0, data - 1),
    // The new length, as a zig-zag varint of one byte.
    (BLOCK_BYTES - count) * 2,
    ...FILE.subarray(data, data + BLOCK_BYTES - count),
    ...marker,
  );
}

async function readAsync(file: Uint8Array): Promise<unknown[]> {
  return await Array.fromAsync(AvroReader.fromBuffer(file).iterRecords());
}

function readSync(file: Uint8Array): unknown[] {
  return [...SyncAvroReader.fromBuffer(file).iterRecords()];
}

describe("A deflate file of Apache Avro's Python library", () => {
  it("is read by the async reader", async () => {
    assertEquals(await readAsync(FILE), RECORDS);
  });

  it("is read by the sync reader", () => {
    assertEquals(readSync(FILE), RECORDS);
  });

  // Without the three extra bytes and one byte of the deflate data.
  it("is refused by the async reader when its data is cut", async () => {
    await assertRejects(() => readAsync(cutBlock(4)), TypeError);
  });

  it("is refused by the sync reader when its data is cut", () => {
    assertThrows(
      () => readSync(cutBlock(4)),
      Error,
      "Invalid deflate data",
    );
  });
});
