/*
 * Counts checks, collects differences, and reports them at the end.
 */
import { FROM, HAS_FIXED_SEEDS, TO } from "./library.ts";

interface Difference {
  seed: number;
  /** What was done. */
  what: string;
  got: string;
  expected: string;
}

/** A difference that is known. */
export interface ExpectedDifference {
  reason: string;
  matches: (difference: Difference) => boolean;
  /** Whether the fixed seeds do not have it, so that it need not happen. */
  isRare?: boolean;
}

/**
 * What async in fuzz_peer.ts gives instead of "an error" if sync ignores what it
 * refuses, see EXPECTED_DIFFERENCES in serialization_fuzz.ts.
 */
export const EXTRA_BYTES =
  "an error, as a block has bytes after its compressed data";

/** What a process has found. It can send this to another one. */
export interface Findings {
  checks: number;
  differences: Difference[];
}

const findings: Findings = { checks: 0, differences: [] };

/** Returns what was found until now. */
export const getFindings = (): Findings => findings;

/** Adds what another process has found. */
export function addFindings({ checks, differences }: Findings): void {
  findings.checks += checks;
  findings.differences = findings.differences.concat(differences);
}

/** Returns a value as JSON, or "undefined", which JSON does not have. */
const toText = (value: unknown) => JSON.stringify(value) ?? "undefined";

let lastExpected: unknown;
let lastText = "undefined";

/**
 * Returns the text of what is expected. Many checks in a row expect the same
 * object, which nothing changes, and making its text takes longer than a check.
 */
function toExpectedText(expected: unknown): string {
  if (expected !== lastExpected || typeof expected !== "object") {
    lastText = toText(expected);
    lastExpected = expected;
  }
  return lastText;
}

/** Runs something, and returns its result or its error as text. */
async function attempt(run: () => unknown): Promise<string> {
  try {
    return toText(await run());
  } catch (error) {
    return `failed: ${error}`;
  }
}

/** Checks one result. `run` can fail, which is a difference as well. */
export async function check(
  seed: number,
  what: string,
  run: () => unknown,
  expected: unknown,
): Promise<void> {
  findings.checks++;
  const got = await attempt(run);
  const text = toExpectedText(expected);
  if (got !== text) {
    findings.differences.push({ seed, what, got, expected: text });
  }
}

/**
 * Checks that something fails, in any way. `expected` is the error of the other
 * library, for the report: the texts of two libraries cannot be compared.
 */
export async function checkFails(
  seed: number,
  what: string,
  run: () => unknown,
  expected: string,
): Promise<void> {
  findings.checks++;
  const got = await attempt(run);
  if (!got.startsWith("failed")) {
    findings.differences.push({ seed, what, got, expected });
  }
}

/** Returns both texts from a bit before they differ. */
function cut(got: string, expected: string): string[] {
  let start = 0;
  while (start < got.length && got[start] === expected[start]) {
    start++;
  }
  start = Math.max(0, start - 60);
  return [got, expected].map((text) =>
    (start > 0 ? "..." : "") + text.slice(start, start + 200)
  );
}

/**
 * Prints the differences. With the fixed seeds, each of the expected ones must
 * happen.
 * @param task What repeats one seed when `--from` and `--to` are added.
 * @returns Whether everything is as it should be.
 */
export function printResult(
  expected: ExpectedDifference[],
  task?: string,
): boolean {
  const counts = expected.map(() => 0);
  const unexpected = findings.differences.filter((difference) => {
    const index = expected.findIndex(({ matches }) => matches(difference));
    if (index < 0) {
      return true;
    }
    counts[index]++;
    return false;
  });
  // Several seeds can run at the same time, and end in any order.
  unexpected.sort((a, b) => a.seed - b.seed);
  const groups = Map.groupBy(unexpected, ({ what }) => what);
  for (const [what, all] of groups) {
    const seeds = [...new Set(all.map(({ seed }) => seed))];
    const [got, wanted] = cut(all[0].got, all[0].expected);
    console.log(`${what}: ${all.length} times, seeds ${seeds.slice(0, 10)}`);
    console.log(`  got      ${got}\n  expected ${wanted}`);
    // Cases that are not random have a seed below 0, and come with seed 0. How a
    // process ended has the seed after the last, and repeats with all of them.
    const seed = Math.max(0, all[0].seed);
    if (task && seed < TO) {
      console.log(
        `  repeat   deno task ${task} --from=${seed} --to=${seed + 1}`,
      );
    }
  }
  let problems = unexpected.length;
  expected.forEach(({ reason, isRare }, index) => {
    console.log(`${counts[index]} expected differences: ${reason}`);
    if (counts[index] === 0 && HAS_FIXED_SEEDS && !isRare) {
      console.log("  This does not happen any more. Remove it.");
      problems++;
    }
  });
  console.log(
    `seeds ${FROM} to ${
      TO - 1
    }: ${findings.checks} checks, ${problems} problems`,
  );
  return problems === 0;
}
