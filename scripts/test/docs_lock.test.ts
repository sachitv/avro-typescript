import { assert } from "@std/assert";
import { it } from "@std/testing/bdd";
import { parse } from "jsonc";

const ROOT = new URL("../../", import.meta.url);
const read = (path: string) => Deno.readTextFileSync(new URL(path, ROOT));

// Deno writes the version of this library to the lock file of the site, as its
// examples import `../../src`. Every `docs:` task that installs with `--frozen`
// fails when it is another one, and so does the deployment of the site.
it("has the version of the library in the lock file of packages/docs", () => {
  const { name, version } = parse(read("deno.jsonc")) as {
    name: string;
    version: string;
  };
  assert(
    read("packages/docs/deno.lock").includes(`"jsr:${name}@${version}"`),
    "run `deno install --frozen=false` in packages/docs",
  );
});
