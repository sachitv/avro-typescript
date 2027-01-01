import { claimEmptyValues } from "../../../serialization/internal/empty_value_limit.ts";
import { ReadableTap } from "../../../serialization/tap.ts";

/**
 * Most values that a request can make from array items that take no bytes, such
 * as nulls. Anybody can send a request, and the 10 million of other taps would
 * keep a server busy for seconds, for a few bytes.
 */
const MAX_EMPTY_VALUES = 1_000_000;

/** The tap that a server reads a request with. */
export class RequestTap extends ReadableTap {
  #emptyValuesLeft = MAX_EMPTY_VALUES;

  /**
   * Limits the values in array items that take no bytes to a million in all.
   */
  override claimItems(count: number, emptyValues = 0): void {
    if (emptyValues > 0) {
      this.#emptyValuesLeft = claimEmptyValues(
        this.#emptyValuesLeft,
        count * emptyValues,
        MAX_EMPTY_VALUES,
      );
    }
  }
}
