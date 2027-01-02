/*
 * Builds the library of this branch for the site: the code that the examples
 * import, and its types for the editor. Writes public/lib/.
 *
 * It needs TypeScript 5, as the package of version 7 has no `createProgram`.
 */
import * as esbuild from "esbuild";
import ts from "typescript";

const ROOT = new URL("../../", import.meta.url);
const SOURCE = new URL("../../src/", import.meta.url).pathname;
const OUTPUT = new URL("./public/lib/", import.meta.url).pathname;
const ENTRY_POINTS = {
  "avro-typescript": `${SOURCE}mod.ts`,
  "no-codegen": `${SOURCE}mod_no_codegen.ts`,
};

async function git(...args: string[]): Promise<string | null> {
  try {
    const { success, stdout } = await new Deno.Command("git", {
      cwd: ROOT,
      args,
      stdout: "piped",
      stderr: "null",
    }).output();
    return success ? new TextDecoder().decode(stdout).trim() : null;
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) return null;
    throw error;
  }
}

/** Capture the source of the browser library before building it. */
async function getBuildInfo() {
  const config = await Deno.readTextFile(new URL("deno.jsonc", ROOT));
  const packageConfig = ts.parseConfigFileTextToJson("deno.jsonc", config);
  const version: unknown = packageConfig.config?.version;
  if (packageConfig.error || typeof version !== "string") {
    throw new Error("Could not read the library version from deno.jsonc");
  }
  // A source archive might be extracted inside another Git checkout.
  const commit = await git("rev-parse", "--show-prefix") === ""
    ? await git("rev-parse", "HEAD")
    : null;
  const [branch, release, status] = commit
    ? await Promise.all([
      git("symbolic-ref", "--quiet", "--short", "HEAD"),
      git(
        "describe",
        "--tags",
        "--exact-match",
        "--match",
        version,
        "--match",
        `v${version}`,
        "HEAD",
      ),
      git("status", "--porcelain"),
    ])
    : [null, null, null];

  const github = Deno.env.get("GITHUB_ACTIONS") === "true";
  const ci = github || Deno.env.get("CI") === "true";
  const author = ci
    ? ""
    : (Deno.env.get("DOCS_BUILD_AUTHOR") ?? "").replace(/\s+/g, " ").trim();
  const parts = [
    ci
      ? "Built in CI"
      : author
      ? `Built locally by ${author}`
      : "Built locally",
  ];
  parts.push(release ? `release ${release}` : `package ${version}`);

  // GitHub checks out PRs at the tested merge commit, not the tip of the PR.
  const githubCheckout = github && commit &&
    Deno.env.get("GITHUB_SHA") === commit;
  const pullBranch = githubCheckout && Deno.env.get("GITHUB_HEAD_REF");
  const ciBranch =
    githubCheckout && Deno.env.get("GITHUB_REF_TYPE") === "branch"
      ? Deno.env.get("GITHUB_REF_NAME")
      // Cloudflare builds the tip of a branch, and names it here.
      : Deno.env.get("CF_PAGES_BRANCH");
  if (pullBranch) parts.push(`PR branch ${pullBranch} (merge checkout)`);
  else if (branch || ciBranch) parts.push(`branch ${branch || ciBranch}`);
  else if (commit && !release) parts.push("detached HEAD");

  parts.push(commit ? `commit ${commit}` : "commit unavailable");
  if (status) parts.push("uncommitted changes");
  return { commit, label: parts.join(" · ") };
}

const buildInfo = await getBuildInfo();
await Deno.mkdir(OUTPUT, { recursive: true });
for await (const { name } of Deno.readDir(OUTPUT)) {
  await Deno.remove(OUTPUT + name);
}

await esbuild.build({
  entryPoints: ENTRY_POINTS,
  outdir: OUTPUT,
  bundle: true,
  // Both entry points have to share their classes.
  splitting: true,
  format: "esm",
  platform: "browser",
  target: "es2022",
  minifySyntax: true,
  minifyWhitespace: true,
});
await esbuild.stop();

const program = ts.createProgram(Object.values(ENTRY_POINTS), {
  allowImportingTsExtensions: true,
  declaration: true,
  emitDeclarationOnly: true,
  lib: ["lib.esnext.d.ts", "lib.dom.d.ts", "lib.dom.iterable.d.ts"],
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  rootDir: SOURCE,
  strict: true,
  target: ts.ScriptTarget.ES2022,
  types: [],
});
const problems = ts.getPreEmitDiagnostics(program);
if (problems.length > 0) {
  throw new Error(ts.formatDiagnostics(problems, {
    getCanonicalFileName: (name) => name,
    getCurrentDirectory: () => SOURCE,
    getNewLine: () => "\n",
  }));
}

/** The text of each declaration file, by its path. */
const types: Record<string, string> = {};
program.emit(undefined, (path, text) => {
  // The editor does not resolve an import that ends with `.ts`.
  types[path.slice(SOURCE.length)] = text.replace(
    /((?:from|import\()\s*"\.[^"]*)\.ts"/g,
    '$1"',
  );
});
await Deno.writeTextFile(`${OUTPUT}types.json`, JSON.stringify(types));
await Deno.writeTextFile(
  new URL("./src/.build-info.json", import.meta.url),
  JSON.stringify(buildInfo),
);
console.log(`The library and ${Object.keys(types).length} files with types`);
