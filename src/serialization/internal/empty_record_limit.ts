import {
  countEmptyValues,
  countResolvedEmptyValues,
} from "../../schemas/complex/empty_values.ts";
import type { Resolver } from "../../schemas/resolver.ts";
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
 * @internal
 */
export class EmptyRecordLimit {
  readonly #writer: Type;
  readonly #resolver: Resolver | undefined;
  readonly #max: number;
  #left: number;
  #valuesPerRecord: number | undefined;

  /**
   * Starts a count for one file.
   * @param writer The type the file was written with.
   * @param resolver Reads the records into another type, if there is one.
   * @param maxItemsPerRecord The parser's option, which raises the limit when it
   * is higher, as it does for array items.
   */
  constructor(writer: Type, resolver?: Resolver, maxItemsPerRecord = 0) {
    this.#writer = writer;
    this.#resolver = resolver;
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
    if (count === 0) {
      return;
    }
    // Only now, as it reads a record when there is a resolver. If that fails, so
    // would the first record.
    this.#valuesPerRecord ??= this.#resolver
      ? countResolvedEmptyValues(this.#writer, this.#resolver)
      : countEmptyValues(this.#writer);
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
