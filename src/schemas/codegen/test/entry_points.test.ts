import { assert, assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import * as main from "../../../mod.ts";
import * as noCodegen from "../../../mod_no_codegen.ts";
import { getCodegen } from "../codegen.ts";

const SRC = new URL("../../../", import.meta.url);

/** Reads a module and everything of this package that it imports. */
async function readModules(
  url: URL,
  modules = new Map<string, string>(),
): Promise<Map<string, string>> {
  if (!modules.has(url.href)) {
    const text = await Deno.readTextFile(url);
    modules.set(url.href, text);
    for (const [, path] of text.matchAll(/(?:from|import)\s*\(?"(\.[^"]+)"/g)) {
      await readModules(new URL(path!, url), modules);
    }
  }
  return modules;
}

/** The modules that can make code out of text. Comments count as well. */
async function modulesWithCodegen(entryPoint: string): Promise<string[]> {
  const modules = await readModules(new URL(entryPoint, SRC));
  assert(modules.size > 100);
  return [...modules]
    .filter(([, text]) => /\bnew Function\b|\bFunction\(|\beval\(/.test(text))
    .map(([url]) => url.slice(SRC.href.length));
}

describe("entry points", () => {
  it("have the same exports", () => {
    assertEquals(Object.keys(main), Object.keys(noCodegen));
  });

  it("have code generation only in the main one", async () => {
    assertEquals(await modulesWithCodegen("mod.ts"), [
      "mod.ts",
      "schemas/codegen/function_codegen.ts",
    ]);
    assertEquals(await modulesWithCodegen("mod_no_codegen.ts"), []);
  });

  it("turns code generation on when the main one is imported", () => {
    assert(getCodegen() !== undefined);
  });
});
