/*
 * Runs each example in Deno, and compares what it logs with the file next to it
 * that the site shows. `site.test.ts` does the same in browsers.
 *
 *   deno task docs:test             compares
 *   deno task docs:test:update      writes the files
 */
import { assertEquals } from "@std/assert";
import { formatLog } from "../src/playground/format.ts";
import { listExamples, readOutput } from "./list_examples.ts";

const UPDATE = Deno.args.includes("--update");

for (const name of await listExamples()) {
  Deno.test(`the example ${name}`, async () => {
    const path = new URL(`../examples/${name}.ts`, import.meta.url);
    const lines: string[] = [];
    const original = { ...console };
    for (const level of ["log", "info", "warn", "error", "debug"] as const) {
      console[level] = (...values: unknown[]) => {
        lines.push(formatLog(values));
      };
    }
    try {
      await import(path.href);
    } finally {
      Object.assign(console, original);
    }
    const output = lines.join("\n") + "\n";
    if (UPDATE) {
      await Deno.writeTextFile(
        new URL(`../examples/${name}.out`, import.meta.url),
        output,
      );
    }
    assertEquals(output, await readOutput(name));
  });
}

Deno.test("the README has the same programs", async () => {
  const readme = await Deno.readTextFile(
    new URL("../../../README.md", import.meta.url),
  );
  const programs = Array.from(
    readme.matchAll(/^```typescript\n(.*?)^```\n\n```text\n(.*?)^```/gms),
    ([, code, output]) => ({ code, output }),
  );
  const expected = await Promise.all(
    ["quickstart", "quickstart_file"].map(async (name) => ({
      code: await Deno.readTextFile(
        new URL(`../examples/${name}.ts`, import.meta.url),
      ),
      output: await readOutput(name),
    })),
  );
  assertEquals(programs, expected);
});
