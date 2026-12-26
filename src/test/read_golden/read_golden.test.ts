import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { headerId } from "./encode.ts";
import {
  assertOutcomeHeadersKnown,
  computeGoldenResults,
  GOLDEN_PATH,
  type GoldenFile,
} from "./read_golden.ts";

describe("container read path golden results", () => {
  it("matches the recorded results for every case and input", async () => {
    const recorded = JSON.parse(
      await Deno.readTextFile(GOLDEN_PATH),
    ) as GoldenFile;

    const actual = await computeGoldenResults();

    // Compare the file digests first, so a writer change that alters the
    // inputs fails here instead of silently changing every outcome.
    assertEquals(
      actual.caseFileSha256,
      recorded.caseFileSha256,
      "case file SHA-256 digests",
    );
    assertOutcomeHeadersKnown(recorded.cases, recorded.headers);

    // Header IDs are derived from contents, so comparing IDs in the outcomes
    // compares headers; check the recorded table still matches its IDs.
    for (const [id, header] of Object.entries(recorded.headers)) {
      assertEquals(await headerId(header), id, `header ${id}`);
    }

    assertEquals(Object.keys(actual.cases), Object.keys(recorded.cases));
    // Compare input by input so a failure names the case and input.
    for (const [name, outcomes] of Object.entries(recorded.cases)) {
      assertEquals(
        Object.keys(actual.cases[name]),
        Object.keys(outcomes),
        `inputs of case "${name}"`,
      );
      for (const [input, outcome] of Object.entries(outcomes)) {
        assertEquals(
          actual.cases[name][input],
          outcome,
          `case "${name}", input "${input}"`,
        );
      }
    }
    assertEquals(
      Object.keys(actual.lifecycle),
      Object.keys(recorded.lifecycle),
    );
    for (const [input, lifecycle] of Object.entries(recorded.lifecycle)) {
      assertEquals(
        actual.lifecycle[input],
        lifecycle,
        `lifecycle, input "${input}"`,
      );
    }
  });
});
