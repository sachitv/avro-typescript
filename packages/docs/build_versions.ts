/**
 * Builds the site, and the site of the newest release of the last two major versions
 * in a folder of it, such as `/1.2.0/`. Each is built from the tag of that release.
 */
import { planVersions, type Version } from "./src/versions.ts";

const ROOT = new URL("../../", import.meta.url).pathname;
const DIST = new URL("./dist/", import.meta.url).pathname;
/** Releases before these files were there have no site to build. */
const NEEDED = "packages/docs/src/versions.ts";

async function run(
  cwd: string,
  command: string,
  args: string[],
  env: Record<string, string> = {},
): Promise<void> {
  const { success } = await new Deno.Command(command, { cwd, args, env })
    .spawn().status;
  if (!success) {
    throw new Error(`${command} ${args.join(" ")} failed in ${cwd}`);
  }
}

async function git(...args: string[]): Promise<string | null> {
  const { success, stdout } = await new Deno.Command("git", {
    cwd: ROOT,
    args,
    stderr: "null",
  }).output();
  return success ? new TextDecoder().decode(stdout).trim() : null;
}

const tags: string[] = [];
for (const tag of (await git("tag", "--list"))?.split("\n") ?? []) {
  if (await git("cat-file", "-e", `${tag}:${NEEDED}`) !== null) {
    tags.push(tag);
  }
}
const { releases, redirects } = planVersions(tags);
const versions: Version[] = [
  { label: "main", path: "/" },
  ...releases.map((label) => ({ label, path: `/${label}/` })),
];
const env = { DOCS_VERSIONS: JSON.stringify(versions) };

await run(ROOT, Deno.execPath(), ["task", "docs:build"], env);

for (const release of releases) {
  const folder = await Deno.makeTempDir({ prefix: `docs-${release}-` });
  try {
    await run(ROOT, "git", ["worktree", "add", "--detach", folder, release]);
    await run(folder, Deno.execPath(), ["task", "docs:build"], {
      ...env,
      DOCS_BASE: `/${release}`,
      // It is the branch of the site around it, and not of this release.
      CF_PAGES_BRANCH: "",
    });
    await Deno.rename(`${folder}/packages/docs/dist`, DIST + release)
      .catch((error) => {
        // The folder for temporary files can be on another disk.
        if (error.code !== "EXDEV") throw error;
        return run(ROOT, "cp", [
          "-r",
          `${folder}/packages/docs/dist`,
          DIST + release,
        ]);
      });
  } finally {
    await git("worktree", "remove", "--force", folder);
  }
}

// Cloudflare reads these two. Search engines should only find one version.
await Deno.writeTextFile(
  `${DIST}_headers`,
  releases.map((release) => `/${release}/*\n  X-Robots-Tag: noindex\n`).join(
    "",
  ),
);
await Deno.writeTextFile(
  `${DIST}_redirects`,
  Object.entries(redirects).map(([from, to]) =>
    // The main site might not have the page of an old version.
    `/${from}/* ${to === "/" ? to : `${to}:splat`} 302\n`
  ).join(""),
);
console.log(`Versions: ${versions.map(({ label }) => label).join(", ")}`);
