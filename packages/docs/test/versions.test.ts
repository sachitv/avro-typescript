import { assertEquals } from "@std/assert";
import { planVersions } from "../src/versions.ts";

Deno.test("the newest release of the last two major versions has a folder", () => {
  assertEquals(
    planVersions(["1.9.0", "0.7.0", "1.10.0", "2.0.0", "1.10.0-rc.1", "v3"]),
    {
      releases: ["2.0.0", "1.10.0"],
      redirects: { "1.9.0": "/1.10.0/", "0.7.0": "/" },
    },
  );
});

Deno.test("there are no folders before the first release", () => {
  assertEquals(planVersions([]), { releases: [], redirects: {} });
});
