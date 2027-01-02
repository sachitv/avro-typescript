import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  createType,
  RecordResolverCache,
  type ResolverOptions,
} from "../mod_no_codegen.ts";

describe("RecordResolverCache of mod_no_codegen.ts", () => {
  it("is a class that takes ResolverOptions", () => {
    const options: ResolverOptions = { ignoreNamespaces: true };
    const cache = new RecordResolverCache(options);
    assertEquals(cache.ignoreNamespaces, true);

    const fields = [{ name: "id", type: "int" }];
    const writer = createType({ type: "record", name: "a.User", fields });
    const reader = createType({ type: "record", name: "b.User", fields });
    const bytes = new Uint8Array(writer.toSyncBuffer({ id: 1 }));
    assertEquals(reader.createResolver(writer, cache).fromBytes(bytes), {
      id: 1,
    });
  });
});
