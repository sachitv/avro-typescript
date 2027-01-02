/*
 * Builds the library of this branch for the site: the code that the examples
 * import, and its types for the editor. Writes public/lib/.
 *
 * It needs TypeScript 5, as the package of version 7 has no `createProgram`.
 */
import * as esbuild from "esbuild";
import ts from "typescript";

const SOURCE = new URL("../../src/", import.meta.url).pathname;
const OUTPUT = new URL("./public/lib/", import.meta.url).pathname;
const ENTRY_POINTS = {
  "avro-typescript": `${SOURCE}mod.ts`,
  "no-codegen": `${SOURCE}mod_no_codegen.ts`,
};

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
console.log(`The library and ${Object.keys(types).length} files with types`);
