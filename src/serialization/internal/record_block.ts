import type { SyncReadableTapLike } from "../tap_sync.ts";
import { InvalidBlockError } from "../container/errors.ts";
import { DirectSyncReadableTap } from "../direct_tap_sync.ts";
import type { Block } from "./block_iterator.ts";
import type { EmptyRecordLimit } from "./empty_record_limit.ts";

/** What reads the records of a block, for all blocks of a file. */
export interface RecordReading {
  /** The writer's schema, or the resolver from it to the reader's. */
  readonly records: { readSync(tap: SyncReadableTapLike): unknown };
  /** The parser's limit on array items and map entries, if it has one. */
  readonly maxItemsPerRecord: number | undefined;
  /** What is left of the limit on records that take no bytes, for all blocks. */
  readonly emptyRecords: EmptyRecordLimit;
  /** Throws when the parser has given up its source. */
  assertNotReleased(): void;
}

/** A block whose values are its records, decoded one at a time. */
export class RecordBlock implements Block {
  readonly #reading: RecordReading;
  readonly #tap: DirectSyncReadableTap;
  readonly #offset: number;
  readonly #count: number;
  #left: number;

  /**
   * Makes a block that starts at its first record.
   * @param reading What reads the records.
   * @param block The block's place in the file, record count and data.
   * @throws InvalidBlockError when the file has too many records without bytes.
   */
  constructor(
    reading: RecordReading,
    block: { offset: number; count: number; data: Uint8Array },
  ) {
    reading.emptyRecords.claim(block.offset, block.count);
    this.#reading = reading;
    this.#tap = new DirectSyncReadableTap(block.data);
    this.#offset = block.offset;
    this.#count = block.count;
    this.#left = block.count;
  }

  /** How many records are still to be read. */
  get left(): number {
    return this.#left;
  }

  /** Reads the next record. */
  read(): unknown {
    const { records, maxItemsPerRecord } = this.#reading;
    this.#reading.assertNotReleased();
    this.#tap.limitItems(maxItemsPerRecord);
    this.#left--;
    return records.readSync(this.#tap);
  }

  /** Checks that no data is left after the last record. */
  assertComplete(): void {
    this.#reading.assertNotReleased();
    if (this.#tap.canReadMore()) {
      throw new InvalidBlockError(
        this.#offset,
        `data left over after its ${this.#count} records`,
      );
    }
  }
}
