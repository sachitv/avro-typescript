/**
 * Golden results for the container read path.
 *
 * Reads a corpus of container files through every reader input (async buffer,
 * Blob, and streams in several chunkings; sync buffer and streams) and records
 * what happened: a SHA-256 of each case's file bytes, the header (magic,
 * metadata, and sync marker), how many records were read, a digest of them,
 * and the error, if any. It also records how a reader behaves across iterations
 * (reading twice, stopping early). The results were generated from the read
 * path as it was before the move to the forward reader (see
 * `PLAN-async-file-reading.md`, Phase 3), so a new read path can be checked
 * against them: it must produce the same results, except for the changes its
 * lists in `read_golden.test.ts` accept, applied with `applyExpectedChanges` in
 * `expected_changes.ts`.
 *
 * Differences between inputs that are recorded on purpose, so a change to them
 * shows up as a failure rather than going unnoticed:
 *
 * - The sync readers have no built-in deflate decoder (deflate uses
 *   `DecompressionStream`, which has no synchronous form), so deflate files
 *   fail on the sync inputs with "Unsupported codec: deflate" and read on the
 *   async ones.
 * - Error messages for the same failure differ between inputs (each buffer or
 *   stream adapter words its bounds errors its own way), so outcomes are kept
 *   per input.
 *
 * Messages of errors the JavaScript engine builds (such as `JSON.parse`'s
 * `SyntaxError`, and engine-worded `TypeError`s) change between engine
 * versions, so only their name is recorded; see `ENGINE_ERROR_NAMES` and
 * `ENGINE_TYPE_ERROR_PATTERN` in `encode.ts`.
 *
 * The module is split by job: `corpus.ts` holds the schemas, value tables,
 * codecs, file builders, `structureOffsets`, `goldenCases`, and the
 * `GoldenCase` type; `inputs.ts` holds the stream helpers, openers, and
 * `INPUTS`; `encode.ts` holds the value, header, and error encoders, header
 * IDs, and hashes; `expected_changes.ts` holds the expected-change types and
 * their appliers; and this file holds the result types,
 * `computeGoldenResults`, `readLifecycle`, and `assertOutcomeHeadersKnown`.
 *
 * Regenerate with `deno task golden:update` only when a behaviour change is
 * intended, and review the diff of `test-data/golden/read_results.json`.
 */

import type { ParsedAvroHeader } from "../../serialization/avro_file_parser.ts";
import { type GoldenCase, goldenCases } from "./corpus.ts";
import {
  type EncodedHeader,
  encodeError,
  encodeHeader,
  encodeValue,
  headerId,
  sha256Bytes,
  sha256Hex,
} from "./encode.ts";
import { INPUTS, type OpenedReader, type Opener } from "./inputs.ts";

/** Where the golden results live, relative to the repository root. */
export const GOLDEN_PATH = "test-data/golden/read_results.json";

/** What reading one case through one input produced. */
export interface Outcome {
  /** ID of the header read, in {@link GoldenFile.headers}. */
  header?: string;
  recordCount: number;
  /** SHA-256 of the encoded records read before the end or the error. */
  recordsDigest: string;
  error?: { name: string; message: string };
}

/** Results for every case, keyed by case name, then input name. */
export type GoldenResults = Record<string, Record<string, Outcome>>;

/** How one input's reader behaves across iterations of the same file. */
export interface Lifecycle {
  /** Records from a full first iteration, then from calling it again. */
  readTwice: [number, number];
  /**
   * Records from stopping after 5, then from calling `iterRecords` again, and
   * whether `getHeader` still works after stopping.
   */
  stopEarly: { again: number; header: boolean };
}

export type { EncodedHeader };

/** Everything stored in the golden file. */
export interface GoldenFile {
  /** SHA-256 (hex) of each case's file bytes, keyed by case name. */
  caseFileSha256: Record<string, string>;
  /**
   * Each distinct header read, stored once under an ID derived from its
   * contents ({@link headerId}), so outcomes can refer to it and a changed
   * header shows up as a changed ID.
   */
  headers: Record<string, EncodedHeader>;
  cases: GoldenResults;
  /** Lifecycle of each input over the `multi-block` case. */
  lifecycle: Record<string, Lifecycle>;
}

/**
 * Throws when an outcome refers to a header ID that is missing from
 * `headers`, so a recorded header cannot go unnoticed when it is dropped.
 */
export function assertOutcomeHeadersKnown(
  cases: GoldenResults,
  headers: Record<string, EncodedHeader>,
): void {
  for (const [name, outcomes] of Object.entries(cases)) {
    for (const [input, outcome] of Object.entries(outcomes)) {
      if (
        outcome.header !== undefined &&
        headers[outcome.header] === undefined
      ) {
        throw new Error(
          `case "${name}", input "${input}" refers to missing header "${outcome.header}"`,
        );
      }
    }
  }
}

async function finish(
  records: unknown[],
  header: ParsedAvroHeader | undefined,
  error: Outcome["error"],
  headers: Record<string, EncodedHeader>,
): Promise<Outcome> {
  const outcome: Outcome = {
    recordCount: records.length,
    recordsDigest: await sha256Hex(JSON.stringify(records.map(encodeValue))),
  };
  if (header !== undefined) {
    const encoded = encodeHeader(header);
    const id = await headerId(encoded);
    headers[id] = encoded;
    outcome.header = id;
  }
  if (error !== undefined) {
    outcome.error = error;
  }
  return outcome;
}

/** Reads everything from `reader`, adding its header to `headers`. */
export async function readOutcome(
  reader: OpenedReader,
  headers: Record<string, EncodedHeader>,
): Promise<Outcome> {
  const records: unknown[] = [];
  let header: ParsedAvroHeader | undefined;
  let error: Outcome["error"];
  try {
    header = await reader.getHeader();
    for await (const record of reader.iterRecords()) {
      records.push(record);
    }
  } catch (e) {
    error = encodeError(e);
  }
  return await finish(records, header, error, headers);
}

async function count(records: AsyncIterableIterator<unknown>): Promise<number> {
  let n = 0;
  for await (const _ of records) {
    n++;
  }
  return n;
}

/** Records how a reader opened by `open` behaves across iterations of `c`. */
export async function readLifecycle(
  open: Opener,
  c: GoldenCase,
): Promise<Lifecycle> {
  const twice = open(c);
  const first = await count(twice.iterRecords());
  const second = await count(twice.iterRecords());

  const early = open(c);
  let seen = 0;
  for await (const _ of early.iterRecords()) {
    if (++seen === 5) {
      break;
    }
  }
  // Ask for the header before resuming, to record its state at the stop.
  let header = true;
  try {
    await early.getHeader();
  } catch {
    header = false;
  }
  const again = await count(early.iterRecords());
  return { readTwice: [first, second], stopEarly: { again, header } };
}

/** Reads every case through every input, and each input's lifecycle. */
export async function computeGoldenResults(): Promise<GoldenFile> {
  const headers: Record<string, EncodedHeader> = {};
  const cases: GoldenResults = {};
  const all = await goldenCases();
  const caseFileSha256: Record<string, string> = {};
  for (const c of all) {
    caseFileSha256[c.name] = await sha256Bytes(c.bytes);
  }
  for (const c of all) {
    cases[c.name] = {};
    for (const [input, open] of Object.entries(INPUTS)) {
      cases[c.name][input] = await readOutcome(open(c), headers);
    }
  }
  const multi = all.find((c) => c.name === "multi-block")!;
  const lifecycle: Record<string, Lifecycle> = {};
  for (const [input, open] of Object.entries(INPUTS)) {
    lifecycle[input] = await readLifecycle(open, multi);
  }
  return { caseFileSha256, headers, cases, lifecycle };
}
