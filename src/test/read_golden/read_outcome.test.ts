import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { readOutcome } from "./read_golden.ts";

describe("readOutcome", () => {
  it("records a failure that throws undefined", async () => {
    const outcome = await readOutcome({
      getHeader: () => Promise.reject(undefined),
      async *iterRecords() {},
    }, {});
    assertEquals(outcome.error, { name: "not an Error", message: "undefined" });
  });
});
