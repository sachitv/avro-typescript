import { build, emptyDir } from "@deno/dnt";
import { parse } from "@std/jsonc";

const denoConfigText = await Deno.readTextFile("./deno.jsonc");
const denoConfig = parse(denoConfigText) as { version?: string };
const pkgVersion = typeof denoConfig.version === "string"
  ? denoConfig.version
  : "0.0.0";

// Produce the npm package artifacts from the canonical Deno entrypoint.
await emptyDir("./npm");

await build({
  typeCheck: false,
  test: false,
  scriptModule: false,
  entryPoints: [
    "./src/mod.ts",
    { name: "./no-codegen", path: "./src/mod_no_codegen.ts" },
  ],
  outDir: "./npm",
  package: {
    name: "@sachitv/avro-typescript",
    version: pkgVersion,
    description:
      "Avro schema parsing, serialization, and RPC helpers for TypeScript runtimes.",
    license: "MIT",
    repository: {
      type: "git",
      url: "git+https://github.com/sachitv/avro-typescript",
    },
    bugs: {
      url: "https://github.com/sachitv/avro-typescript/issues",
    },
    homepage: "https://github.com/sachitv/avro-typescript",
    engines: {
      node: ">=22",
    },
    // This one registers the code generator, so a bundler must not skip it.
    sideEffects: ["./esm/mod.js"],
    publishConfig: {
      access: "public",
    },
    type: "module",
    exports: {
      ".": {
        import: "./esm/mod.js",
        types: "./esm/mod.d.ts",
      },
      "./no-codegen": {
        import: "./esm/mod_no_codegen.js",
        types: "./esm/mod_no_codegen.d.ts",
      },
    },
  },
  packageManager: "npm",
  shims: {
    deno: "dev",
  },
  compilerOptions: {
    // The first with private fields. For older ones, each use of `#field` is
    // replaced with a lookup in a WeakMap, which makes the library much slower.
    target: "ES2022",
    lib: ["ESNext", "DOM"],
  },
});
