import { countEmptyValues } from "../../schemas/complex/empty_values.ts";
import type { Type } from "../../schemas/type.ts";
import { InvalidBlockError } from "../container/errors.ts";
import { MAX_EMPTY_VALUES } from "./empty_value_limit.ts";

/**
 * Limits the values that the records of a file make out of no bytes.
 *
 * For a schema such as `"null"`, or a record without fields, all a block has is
 * the number of its records. Nothing shows whether that is right, and the end of
 * the data does not stop the loop over them. A file of 64 bytes could claim a
 * trillion of them, which would take days to iterate over, and end the process
 * when they are collected.
 *
 * The taps have the same limit for array items. They start again for each
 * record, so they cannot have this one.
 *
 * Unlike for array items, the defaults that a reader schema adds do not count.
 * To count them, a record has to be read first, and that would call a logical
 * type of the caller's own once too often. How large they are is up to the
 * caller, and not to the file.
 * @internal
 */
export class EmptyRecordLimit {
  readonly #valuesPerRecord: number;
  readonly #max: number;
  #left: number;

  /**
   * Starts a count for one file.
   * @param writer The type the file was written with.
   * @param maxItemsPerRecord The parser's option, which raises the limit when it
   * is higher, as it does for array items.
   */
  constructor(writer: Type, maxItemsPerRecord = 0) {
    this.#valuesPerRecord = countEmptyValues(writer);
    this.#max = Math.max(maxItemsPerRecord, MAX_EMPTY_VALUES);
    this.#left = this.#max;
  }

  /**
   * Claims the records of a block, before any of them is read.
   * @param blockOffset The block's offset in the file, for the error.
   * @param count How many records it has.
   * @throws InvalidBlockError when the file has too many of them.
   */
  claim(blockOffset: number, count: number): void {
    const values = count * this.#valuesPerRecord;
    if (values > this.#left) {
      throw new InvalidBlockError(
        blockOffset,
        `${count} records that take no bytes, which brings the file to more than ${this.#max} values in such records. A maxItemsPerRecord above that allows more.`,
      );
    }
    this.#left -= values;
  }
}
