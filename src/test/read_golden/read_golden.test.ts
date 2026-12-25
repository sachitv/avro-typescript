import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  applyExpectedChanges,
  applyExpectedLifecycleChanges,
  type ExpectedChange,
  type ExpectedLifecycleChange,
} from "./expected_changes.ts";
import { headerId } from "./encode.ts";
import {
  assertOutcomeHeadersKnown,
  computeGoldenResults,
  GOLDEN_PATH,
  type GoldenFile,
} from "./read_golden.ts";

/** The change that moved the readers onto the forward reader. */
const FORWARD_READER = "readers on the forward reader (phase 3)";

const SYNC_INPUTS = ["sync-buffer", "sync-stream-1", "sync-stream-7"];

const block = (offset: number) => `the block at offset ${offset}`;

/**
 * Changes the current read path is expected to make to the recorded results.
 * Add one entry per accepted change, citing the PR that makes it, instead of
 * regenerating the golden file; the file stays the record of the read path it
 * was generated from.
 */
const EXPECTED_CHANGES: readonly ExpectedChange[] = [
  // The records and headers read are the same everywhere; only errors change.
  ...[
    { case: "weather-deflate", inputs: SYNC_INPUTS, codec: "deflate" },
    { case: "weather-zstd", codec: "zstandard" },
    { case: "sync-in-meta", inputs: SYNC_INPUTS, codec: "deflate" },
    { case: "multi-block-deflate", inputs: SYNC_INPUTS, codec: "deflate" },
    {
      case: "multi-block-deflate-reader-schema",
      inputs: SYNC_INPUTS,
      codec: "deflate",
    },
    { case: "unknown-codec", codec: "snappy" },
  ].map(({ codec, ...change }) => ({
    ...change,
    reason: `${FORWARD_READER}: same message, new error class`,
    outcome: {
      error: {
        name: "UnsupportedCodecError",
        message: `Unsupported codec: ${codec}. Provide a custom decoder.`,
      },
    },
  })),
  // Offsets in the "multi-block" file, whose first block starts at 711 and last
  // at 42226 (it ends at 42326), except in "oversized-block-length", a short file
  // whose block starts at 40. The corpus says where each case is cut.
  ...[
    { case: "truncated-in-magic", end: 2, section: "the header" },
    { case: "truncated-in-header", end: 706, section: "the header" },
    { case: "truncated-in-block-head", end: 712, section: block(711) },
    { case: "truncated-in-block-data", end: 719, section: block(711) },
    { case: "truncated-in-block-sync", end: 1271, section: block(711) },
    { case: "truncated-last-byte", end: 42325, section: block(42226) },
    { case: "oversized-block-length", end: 61, section: block(40) },
    { case: "trailing-garbage", end: 42345, section: block(42326) },
  ].map(({ case: name, end, section }) => ({
    case: name,
    reason: `${FORWARD_READER}: was a ReadBufferError worded by each input`,
    outcome: {
      error: {
        name: "TruncatedFileError",
        message:
          `Truncated AVRO file: data ends at offset ${end}, inside ${section}`,
      },
    },
  })),
  {
    case: "negative-block-count",
    reason: `${FORWARD_READER}: the block was silently skipped`,
    outcome: {
      error: {
        name: "InvalidBlockError",
        message:
          "Invalid AVRO file: block at offset 40: negative record count -1",
      },
    },
  },
  {
    case: "negative-block-length",
    reason: `${FORWARD_READER}: was a ReadBufferError worded by each input`,
    outcome: {
      error: {
        name: "InvalidBlockError",
        message:
          "Invalid AVRO file: block at offset 40: negative byte length -1",
      },
    },
  },
  {
    case: "header-negative-size",
    reason: `${FORWARD_READER}: the size used to be ignored`,
    remove: ["header"],
    outcome: {
      recordCount: 0,
      recordsDigest:
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
      error: {
        name: "InvalidHeaderError",
        message: "Invalid AVRO file header: negative metadata block size -18",
      },
    },
  },
  {
    case: "short-non-avro",
    reason: `${FORWARD_READER}: the magic is checked as soon as it arrives`,
    outcome: {
      error: {
        name: "InvalidMagicError",
        message: "Invalid AVRO file: incorrect magic bytes",
      },
    },
  },
  {
    case: "codec-to-string",
    reason: `${FORWARD_READER}: was taken for a decoder named toString`,
    remove: ["header"],
    outcome: {
      error: {
        name: "UnsupportedCodecError",
        message: "Unsupported codec: toString. Provide a custom decoder.",
      },
    },
  },
  {
    case: "corrupted-sync",
    reason: `${FORWARD_READER}: same message, new error class`,
    outcome: {
      error: {
        name: "SyncMismatchError",
        message:
          "Invalid AVRO file: sync marker mismatch for block at offset 1274",
      },
    },
  },
  {
    case: "bad-magic",
    reason: `${FORWARD_READER}: same message, new error class`,
    outcome: {
      error: {
        name: "InvalidMagicError",
        message: "Invalid AVRO file: incorrect magic bytes",
      },
    },
  },
  ...["empty-metadata", "missing-schema"].map((name) => ({
    case: name,
    reason: `${FORWARD_READER}: same message, new error class`,
    outcome: {
      error: {
        name: "InvalidHeaderError",
        message: "AVRO schema not found in metadata",
      },
    },
  })),
  {
    case: "invalid-schema-json",
    reason: `${FORWARD_READER}: was a bare SyntaxError, now its cause`,
    outcome: {
      error: {
        name: "InvalidHeaderError",
        message: "Invalid AVRO file header: avro.schema is not valid JSON",
      },
    },
  },
];

/** Changes the current read path is expected to make to input lifecycles. */
const EXPECTED_LIFECYCLE_CHANGES: readonly ExpectedLifecycleChange[] = [];

describe("container read path golden results", () => {
  it("matches the recorded results for every case and input", async () => {
    const recorded = JSON.parse(
      await Deno.readTextFile(GOLDEN_PATH),
    ) as GoldenFile;
    const expected = applyExpectedChanges(recorded.cases, EXPECTED_CHANGES);
    const expectedLifecycle = applyExpectedLifecycleChanges(
      recorded.lifecycle,
      EXPECTED_LIFECYCLE_CHANGES,
    );

    const actual = await computeGoldenResults();

    // Compare the file digests first, so a writer change that alters the
    // inputs fails here instead of silently changing every outcome.
    assertEquals(
      actual.caseFileSha256,
      recorded.caseFileSha256,
      "case file SHA-256 digests",
    );
    assertOutcomeHeadersKnown(recorded.cases, recorded.headers);
    assertOutcomeHeadersKnown(expected, recorded.headers);

    // Header IDs are derived from contents, so comparing IDs in the outcomes
    // compares headers; check the recorded table still matches its IDs.
    for (const [id, header] of Object.entries(recorded.headers)) {
      assertEquals(await headerId(header), id, `header ${id}`);
    }

    assertEquals(Object.keys(actual.cases), Object.keys(expected));
    // Compare input by input so a failure names the case and input.
    for (const [name, outcomes] of Object.entries(expected)) {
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
      Object.keys(expectedLifecycle),
    );
    for (const [input, lifecycle] of Object.entries(expectedLifecycle)) {
      assertEquals(
        actual.lifecycle[input],
        lifecycle,
        `lifecycle, input "${input}"`,
      );
    }
  });
});
