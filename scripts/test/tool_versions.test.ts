import { assert, assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { parse } from "jsonc";

const ROOT = new URL("../../", import.meta.url);
const WORKFLOWS = new URL(".github/workflows/", ROOT);

const read = (path: string) => Deno.readTextFileSync(new URL(path, ROOT));

const versions = Object.fromEntries(
  read(".tool-versions").split("\n")
    .filter((line) => line && !line.startsWith("#"))
    .map((line) => line.split(" ")),
);

describe(".tool-versions", () => {
  // setup-deno uses the whole file as the version if it finds none, and
  // setup-node takes the first line without a space.
  it("has a version for each tool", () => {
    assertEquals(Object.keys(versions), ["deno", "java", "nodejs", "python"]);
    assert(/^\d+\.\d+\.\d+$/.test(versions.deno), versions.deno);
    for (const line of read(".tool-versions").trim().split("\n")) {
      assert(line.includes(" "), line);
    }
  });

  for (const { name } of Deno.readDirSync(WORKFLOWS)) {
    it(`is where ${name} has its versions from`, () => {
      const inputs = read(`.github/workflows/${name}`).matchAll(
        /^ *["']?((?:deno|java|node|python)-version(?:-file)?)["']?: *(.+)$/gm,
      );
      for (const [, input, value] of inputs) {
        // The versions of Node to test with are a list in the workflow, which
        // begins with the one in the file.
        const isList = input === "node-version" &&
          (value.startsWith(`["${versions.nodejs}", `) ||
            value === "${{ matrix.node-version }}");
        assert(
          isList || input.endsWith("-file") && value === ".tool-versions",
          `use ${input.replace(/-file$/, "")}-file: .tool-versions, ` +
            `not ${input}: ${value}`,
        );
      }
    });
  }

  for (const { name } of Deno.readDirSync(new URL(".devcontainer/", ROOT))) {
    it(`has the same versions as the devcontainer ${name}`, () => {
      const { features } = parse(
        read(`.devcontainer/${name}/devcontainer.json`),
      ) as {
        features: Record<string, { version: string; jdkDistro?: string }>;
      };
      const get = (feature: string) => features[feature].version;
      const java = features["ghcr.io/devcontainers/features/java:1"];
      // What SDKMAN, which installs it, calls Temurin.
      assertEquals(java.jdkDistro, "tem");
      assertEquals({
        deno: get("ghcr.io/devcontainers-community/features/deno:1"),
        java: `temurin-${java.version}`,
        nodejs: get("ghcr.io/devcontainers/features/node:1"),
        python: get("ghcr.io/devcontainers/features/python:1"),
      }, versions);
    });
  }

  it("has the version of Java that interop:install:java installs", () => {
    const { tasks } = parse(read("deno.jsonc")) as {
      tasks: Record<string, string>;
    };
    const version = versions.java.replace("temurin-", "");
    const task = tasks["interop:install:java"];
    assert(task.includes(`openjdk-${version}-jdk`), task);
  });

  it("has the oldest version of Node that the npm package allows", () => {
    const script = read("scripts/build_npm.ts");
    assert(script.includes(`node: ">=${versions.nodejs}"`), versions.nodejs);
  });
});
