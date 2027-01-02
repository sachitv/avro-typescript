import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { InvalidBlockError } from "../../container/errors.ts";
import type { SyncReadableTapLike } from "../../tap_sync.ts";
import { createType } from "../../../type/create_type.ts";
import { EmptyRecordLimit } from "../empty_record_limit.ts";
import { RecordBlock, type RecordReading } from "../record_block.ts";

/** Reads records that are ints, unless told otherwise. */
function reading(overrides: Partial<RecordReading> = {}): RecordReading {
  return {
    records: { readSync: (tap: SyncReadableTapLike) => tap.readInt() },
    maxItemsPerRecord: undefined,
    emptyRecords: new EmptyRecordLimit(createType("int")),
    assertNotReleased() {},
    ...overrides,
  };
}

/** The ints 1, 2 and 3. */
const INTS = { offset: 40, count: 3, data: new Uint8Array([2, 4, 6]) };

describe("RecordBlock", () => {
  it("reads its records in order, and counts those that are left", () => {
    const block = new RecordBlock(reading(), INTS);
    for (const value of [1, 2, 3]) {
      assertEquals(block.left, 4 - value);
      assertEquals(block.read(), value);
    }
    assertEquals(block.left, 0);
    block.assertComplete();
  });

  it("claims its records when it is made, before any is read", () => {
    const emptyRecords = new EmptyRecordLimit(createType("null"));
    const block = { offset: 40, count: 6_000_000, data: new Uint8Array() };
    new RecordBlock(reading({ emptyRecords }), block);
    assertThrows(
      () => new RecordBlock(reading({ emptyRecords }), block),
      InvalidBlockError,
      "block at offset 40: 6000000 records that take no bytes",
    );
  });

  it("can have no records", () => {
    const empty = { offset: 40, count: 0, data: new Uint8Array() };
    const block = new RecordBlock(reading(), empty);
    assertEquals(block.left, 0);
    block.assertComplete();
  });

  it("refuses data that is left over, and says where the block is", () => {
    const block = new RecordBlock(reading(), { ...INTS, count: 2 });
    block.read();
    block.read();
    const error = assertThrows(
      () => block.assertComplete(),
      InvalidBlockError,
      "block at offset 40: data left over after its 2 records",
    );
    assertEquals(error.blockOffset, 40);
  });

  it("limits the items of each record by itself", () => {
    // Claims as many items as the record's value.
    const records = {
      readSync(tap: SyncReadableTapLike) {
        const count = tap.readInt();
        tap.claimItems(count);
        return count;
      },
    };
    const block = new RecordBlock(
      reading({ records, maxItemsPerRecord: 2 }),
      { offset: 0, count: 3, data: new Uint8Array([4, 4, 6]) },
    );
    assertEquals([block.read(), block.read()], [2, 2]);
    assertThrows(() => block.read(), RangeError, "maxItemsPerRecord (2)");
  });

  it("refuses to go on once the source is given up", () => {
    let isReleased = false;
    let reads = 0;
    const block = new RecordBlock(
      reading({
        records: { readSync: () => reads++ },
        assertNotReleased() {
          if (isReleased) {
            throw new Error("released");
          }
        },
      }),
      INTS,
    );
    block.read();
    isReleased = true;
    assertThrows(() => block.read(), Error, "released");
    assertThrows(() => block.assertComplete(), Error, "released");
    assertEquals([reads, block.left], [1, 2]);
  });
});
