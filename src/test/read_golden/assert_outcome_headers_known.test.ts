import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { assertOutcomeHeadersKnown } from "./read_golden.ts";

describe("assertOutcomeHeadersKnown", () => {
  it("accepts known and absent headers, and refuses a missing one", () => {
    const headers = {
      known: { magic: "4f626a01", meta: {}, sync: "0102" },
    };
    assertOutcomeHeadersKnown(
      {
        a: {
          x: { recordCount: 1, recordsDigest: "d", header: "known" },
          y: { recordCount: 1, recordsDigest: "d" },
        },
      },
      headers,
    );
    assertThrows(
      () =>
        assertOutcomeHeadersKnown(
          {
            a: {
              x: { recordCount: 1, recordsDigest: "d", header: "missing" },
            },
          },
          headers,
        ),
      Error,
      "missing header",
    );
  });
});
