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
}

const differences: Difference[] = [];
let checks = 0;

/** Returns a value as JSON, or "undefined", which JSON does not have. */
const toText = (value: unknown) => JSON.stringify(value) ?? "undefined";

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
  checks++;
  const got = await attempt(run);
  const text = toText(expected);
  if (got !== text) {
    differences.push({ seed, what, got, expected: text });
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
  checks++;
  const got = await attempt(run);
  if (!got.startsWith("failed")) {
    differences.push({ seed, what, got, expected });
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
 * @returns Whether everything is as it should be.
 */
export function printResult(expected: ExpectedDifference[]): boolean {
  const counts = expected.map(() => 0);
  const unexpected = differences.filter((difference) => {
    const index = expected.findIndex(({ matches }) => matches(difference));
    if (index < 0) {
      return true;
    }
    counts[index]++;
    return false;
  });
  const groups = Map.groupBy(unexpected, ({ what }) => what);
  for (const [what, all] of groups) {
    const seeds = [...new Set(all.map(({ seed }) => seed))];
    const [got, wanted] = cut(all[0].got, all[0].expected);
    console.log(`${what}: ${all.length} times, seeds ${seeds.slice(0, 10)}`);
    console.log(`  got      ${got}\n  expected ${wanted}`);
  }
  let problems = unexpected.length;
  expected.forEach(({ reason }, index) => {
    console.log(`${counts[index]} expected differences: ${reason}`);
    if (counts[index] === 0 && HAS_FIXED_SEEDS) {
      console.log("  This does not happen any more. Remove it.");
      problems++;
    }
  });
  console.log(
    `seeds ${FROM} to ${TO - 1}: ${checks} checks, ${problems} problems`,
  );
  return problems === 0;
}
