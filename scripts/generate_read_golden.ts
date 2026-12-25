/**
 * Regenerates `test-data/golden/read_results.json` from the current read path.
 *
 * Only run this when a behaviour change is intended, and review the diff: the
 * golden results exist to catch unintended changes to what readers return.
 *
 * Usage: deno task golden:update
 */
import {
  computeGoldenResults,
  GOLDEN_PATH,
} from "../src/test/read_golden/read_golden.ts";

const results = await computeGoldenResults();
await Deno.writeTextFile(GOLDEN_PATH, JSON.stringify(results, null, 2) + "\n");
console.log(`Wrote ${GOLDEN_PATH}`);
