import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../tap_sync.ts";

const LIMIT = 10_000_000;
const MESSAGE =
  "The data has more than 10000000 values in array items that take no bytes, which is the most that one tap reads.";

function newTap(): SyncReadableTap {
  return new SyncReadableTap(new ArrayBuffer(0));
}

function assertLimitError(run: () => void): void {
  const error = assertThrows(run, RangeError);
  assertEquals(error.constructor, RangeError);
  assertEquals(error.message, MESSAGE);
}

describe("SyncReadableTap.claimItems", () => {
  it("makes no values of items that take bytes", () => {
    const tap = newTap();
    tap.claimItems(LIMIT + 1);
    tap.claimItems(LIMIT + 1, 0);
    tap.claimItems(LIMIT, -1);
    tap.claimItems(LIMIT, 1);
  });

  it("multiples each item's values and keeps the total", () => {
    const tap = newTap();
    tap.claimItems(6_000_000, 1);
    tap.claimItems(2_000_000, 2);
    assertLimitError(() => tap.claimItems(1, 1));
  });

  it("refuses a claim over the limit without using it", () => {
    const tap = newTap();
    assertLimitError(() => tap.claimItems(LIMIT + 1, 1));
    tap.claimItems(LIMIT, 1);
  });
});
