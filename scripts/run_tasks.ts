/*
 * Runs tasks of deno.jsonc at the same time:
 *
 *   deno run --allow-run=deno scripts/run_tasks.ts task-a task-b
 *
 * `dependencies` of a task do that too, but they stop the others when one
 * fails, and mix what they print. Here all of them end, and each has its output
 * in one piece. It fails if one of them does.
 */
const results = await Promise.all(Deno.args.map(async (task) => {
  const start = performance.now();
  const { success, stdout, stderr } = await new Deno.Command("deno", {
    args: ["task", task],
  }).output();
  const seconds = ((performance.now() - start) / 1000).toFixed(1);
  console.log(`--- ${task}: ${success ? "ok" : "FAILED"} (${seconds} s)`);
  await Deno.stdout.write(stdout);
  await Deno.stderr.write(stderr);
  return success;
}));
if (results.length === 0) {
  throw new Error("There are no tasks.");
}
Deno.exit(results.every(Boolean) ? 0 : 1);
