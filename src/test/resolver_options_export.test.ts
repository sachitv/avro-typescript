import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import * as main from "../mod.ts";
import * as noCodegen from "../mod_no_codegen.ts";

describe("RecordResolverCache export", () => {
  for (
    const [entry, mod] of [["mod.ts", main], [
      "mod_no_codegen.ts",
      noCodegen,
    ]] as const
  ) {
    it(`is a class in ${entry} that takes ResolverOptions`, () => {
      const options: main.ResolverOptions = { ignoreNamespaces: true };
      const cache = new mod.RecordResolverCache(options);
      assertEquals(cache.ignoreNamespaces, true);

      const fields = [{ name: "id", type: "int" }];
      const writer = mod.createType({ type: "record", name: "a.User", fields });
      const reader = mod.createType({ type: "record", name: "b.User", fields });
      const bytes = new Uint8Array(writer.toSyncBuffer({ id: 1 }));
      assertEquals(reader.createResolver(writer, cache).fromBytes(bytes), {
        id: 1,
      });
    });
  }
});
