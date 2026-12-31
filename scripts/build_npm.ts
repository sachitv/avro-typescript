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
  entryPoints: ["./src/mod.ts"],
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
    sideEffects: false,
    publishConfig: {
      access: "public",
    },
    type: "module",
    exports: {
      ".": {
        import: "./esm/mod.js",
        types: "./esm/mod.d.ts",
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

// Fails the build, and so the release, if the target above does not work.
for await (const path of walkFiles("./npm/esm")) {
  if ((await Deno.readTextFile(path)).includes("__classPrivateField")) {
    throw new Error(`${path} has private fields that were compiled away`);
  }
}

async function* walkFiles(folder: string): AsyncGenerator<string> {
  for await (const entry of Deno.readDir(folder)) {
    const path = `${folder}/${entry.name}`;
    if (entry.isDirectory) yield* walkFiles(path);
    else yield path;
  }
}
