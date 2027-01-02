/*
 * Checks the site that `deno task docs:build` made, in real browsers: each
 * example has to log there what it logs in Deno.
 *
 *   deno task docs:test:site
 *   DOCS_BROWSERS=webkit deno task docs:test:site
 */
import { assert, assertEquals, assertMatch } from "@std/assert";
import { serveDir } from "@std/http/file-server";
import {
  type Browser,
  type BrowserType,
  chromium,
  firefox,
  type Page,
  webkit,
} from "playwright";
import { listExamples, readOutput } from "./list_examples.ts";

const DIST = new URL("../dist/", import.meta.url).pathname;
const CONTENT = new URL("../src/content/docs/", import.meta.url);
/** As in astro.config.ts. */
const BASE = (Deno.env.get("DOCS_BASE") ?? "").replace(/\/$/, "");
const ORIGIN = new URL(Deno.env.get("DOCS_SITE") || "http://site").origin;
const BROWSERS: Record<string, BrowserType> = { chromium, firefox, webkit };
const NAMES = (Deno.env.get("DOCS_BROWSERS") ?? "chromium,firefox").split(",");

/** The files below a folder, such as `rpc/http/index.html`. */
async function listFiles(folder: string, path = ""): Promise<string[]> {
  const files: string[] = [];
  for await (const { name, isDirectory } of Deno.readDir(folder + path)) {
    if (isDirectory) {
      files.push(...await listFiles(folder, `${path}${name}/`));
    } else {
      files.push(path + name);
    }
  }
  return files.sort();
}

const files = new Set(await listFiles(DIST));
const pages = [...files].filter((file) => file.endsWith(".html"));

Deno.test("the site and agent guides identify the browser library build", async () => {
  const { commit } = JSON.parse(
    await Deno.readTextFile(
      new URL("../src/.build-info.json", import.meta.url),
    ),
  );
  if (commit !== null) assertMatch(commit, /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/);
  const githubCommit = Deno.env.get("GITHUB_SHA");
  if (Deno.env.get("GITHUB_ACTIONS") === "true" && githubCommit) {
    assertEquals(commit, githubCommit);
  }
  for (
    const file of [
      "index.html",
      "playground/index.html",
      "start/quickstart/index.html",
    ]
  ) {
    const html = await Deno.readTextFile(DIST + file);
    assert(
      html.includes(`data-build-commit="${commit ?? "unavailable"}"`),
      file,
    );
  }
  for (const file of ["llms.txt", "llms-full.txt", "start/quickstart.md"]) {
    const text = await Deno.readTextFile(DIST + file);
    assertMatch(
      text,
      new RegExp(
        `^> Built (?:locally|in CI).* · commit ${commit ?? "unavailable"}`,
        "m",
      ),
      file,
    );
  }
});

Deno.test("each link leads to a page, and to a heading in it", async () => {
  const ids = new Map<string, Set<string>>();
  const texts = new Map<string, string>();
  for (const page of pages) {
    const html = await Deno.readTextFile(DIST + page);
    texts.set(page, html);
    ids.set(
      page,
      new Set(Array.from(html.matchAll(/\sid="([^"]+)"/g), (m) => m[1])),
    );
  }
  const problems: string[] = [];
  for (const [page, html] of texts) {
    const address = `http://site${BASE}/${page.replace(/index\.html$/, "")}`;
    for (const [, link] of html.matchAll(/<a\b[^>]*\bhref="([^"]+)"/g)) {
      const url = new URL(link.replaceAll("&amp;", "&"), address);
      if (url.origin !== "http://site" && url.origin !== ORIGIN) {
        continue;
      }
      if (!`${url.pathname}/`.startsWith(`${BASE}/`)) {
        problems.push(`${page}: ${link} is outside of the site`);
        continue;
      }
      const path = url.pathname.slice(BASE.length + 1);
      const target = path === "" || path.endsWith("/")
        ? `${path}index.html`
        : path;
      const id = decodeURIComponent(url.hash.slice(1));
      if (!files.has(target)) {
        problems.push(`${page}: ${link}`);
      } else if (id !== "" && id !== "_top" && !ids.get(target)?.has(id)) {
        problems.push(`${page}: ${link} has no such heading`);
      }
    }
  }
  assertEquals(problems, []);
});

Deno.test("the pages for agents have all programs, and working links", async () => {
  const full = await Deno.readTextFile(`${DIST}llms-full.txt`);
  const markdown = [...files].filter((file) => file.endsWith(".md"));
  for (const file of [...markdown, "llms.txt", "llms-full.txt"]) {
    const text = await Deno.readTextFile(DIST + file);
    assert(!/<(Example|Diagram)\b|^import .*\.astro/m.test(text), file);
    for (const [, link] of text.matchAll(/\]\(([^)\s#]*)[^)]*\)/g)) {
      const url = new URL(link || file, `http://site${BASE}/`);
      if (
        (url.origin === "http://site" || url.origin === ORIGIN) && link !== ""
      ) {
        assert(url.pathname.startsWith(`${BASE}/`), `${file}: ${link}`);
        const path = url.pathname.slice(BASE.length + 1);
        assert(files.has(path) || path === "playground/", `${file}: ${link}`);
      }
    }
  }

  const installation = await Deno.readTextFile(`${DIST}start/installation.md`);
  assert(
    installation.includes(
      'import { createType } from "@sachitv/avro-typescript";',
    ),
  );
  const migration = "reference/moving-from-avsc.md";
  const original = await Deno.readTextFile(new URL(migration, CONTENT));
  const exported = await Deno.readTextFile(DIST + migration);
  for (const [program] of original.matchAll(/^```javascript\n[\s\S]*?^```/gm)) {
    assert(exported.includes(program), `lost program text in ${migration}`);
    assert(
      full.includes(program),
      `lost program text from ${migration} in llms-full.txt`,
    );
  }

  const used: string[] = [];
  for (const name of await listExamples()) {
    const code = await Deno.readTextFile(
      new URL(`../examples/${name}.ts`, import.meta.url),
    );
    if (full.includes(code.trim())) {
      used.push(name);
    }
  }
  assertEquals(used, await listExamples(), "every example is in a page");
});

Deno.test("code in the pages comes from the examples", async () => {
  for (const file of await listFiles(CONTENT.pathname)) {
    // The programs of this one are tested by `deno task interop:guide`.
    if (file === "reference/moving-from-avsc.md") {
      continue;
    }
    const text = await Deno.readTextFile(new URL(file, CONTENT));
    const languages = Array.from(text.matchAll(/^```(\w+)/gm), (m) => m[1]);
    assertEquals(
      languages.filter((language) => !["sh", "text"].includes(language)),
      [],
      `${file} has code that no test runs`,
    );
  }
});

/** Opens a page, and collects what goes wrong there. */
async function open(browser: Browser, path: string, width = 1280) {
  const page = await browser.newPage({ viewport: { width, height: 900 } });
  const problems: string[] = [];
  page.on("pageerror", (error) => problems.push(String(error)));
  page.on("console", (message) => {
    if (message.type() === "error") {
      problems.push(message.text());
    }
  });
  page.on("response", (response) => {
    if (response.status() >= 400) {
      problems.push(`${response.status()} ${response.url()}`);
    }
  });
  await page.goto(path);
  return { page, problems };
}

/** The size in `diagrams/`, and the one that Mermaid gave a diagram. */
function getSizes(element: Element): { stored: string; drawn: number[] } {
  const { width, height } = element.querySelector("svg")!.viewBox.baseVal;
  const stored = (element as HTMLElement).style.getPropertyValue("--ratio");
  return { stored, drawn: [width, height] };
}

/** Clicks Run, and returns the output when it is done. */
async function run(page: Page, index: number): Promise<string> {
  const example = page.locator("avro-example").nth(index);
  await example.locator(".run").click();
  await example.and(page.locator("[data-state=ok], [data-state=failed]"))
    .waitFor();
  return `${await example.locator(".output").textContent()}\n`;
}

for (const name of NAMES) {
  Deno.test(`in ${name}`, async (t) => {
    const server = Deno.serve(
      { port: 0, onListen: () => {} },
      (request) =>
        serveDir(request, {
          fsRoot: DIST,
          urlRoot: BASE.slice(1),
          quiet: true,
        }),
    );
    const address = `http://localhost:${server.addr.port}${BASE}/`;
    const browser = await BROWSERS[name].launch();
    try {
      for (const file of pages.filter((page) => page !== "404.html")) {
        await t.step(file, async () => {
          const path = address + file.replace(/index\.html$/, "");
          const { page, problems } = await open(browser, path);
          if (file !== "playground/index.html") {
            const names = await page.locator("avro-example").evaluateAll(
              (all) => all.map((one) => (one as HTMLElement).dataset),
            );
            for (const [index, { name, code }] of names.entries()) {
              if (code !== undefined) {
                assertEquals(await run(page, index), await readOutput(name!));
              }
            }
          }
          for (const diagram of await page.locator("avro-diagram").all()) {
            await diagram.locator("svg").waitFor();
            const cut = await diagram.evaluate((element) => {
              const svg = element.querySelector("svg")!;
              const box = svg.getBoundingClientRect();
              return Array.from(
                svg.querySelectorAll("text, foreignObject"),
                (text) => ({
                  text: text.textContent,
                  box: text.getBoundingClientRect(),
                }),
              ).filter(({ box: { left, right, top, bottom } }) =>
                left < box.left - 1 || right > box.right + 1 ||
                top < box.top - 1 || bottom > box.bottom + 1
              ).map(({ text }) => text);
            });
            assertEquals(cut, [], "text that is cut off");
            const { stored, drawn } = await diagram.evaluate(getSizes);
            for (const [index, size] of stored.split(" / ").entries()) {
              // Each browser measures text in a slightly different way.
              assert(
                Math.abs(Number(size) - drawn[index]) <= 0.05 * drawn[index],
                `change "size" in diagrams/ from ${stored} to ${drawn}`,
              );
            }
          }
          await page.setViewportSize({ width: 375, height: 800 });
          // The editor of the playground only follows the new size 5 to 45 ms
          // later, and the page is 751 wide until then.
          const getWidth = () =>
            page.evaluate(() => document.documentElement.scrollWidth);
          let width = await getWidth();
          for (let tries = 0; width > 375 && tries < 20; tries++) {
            await page.waitForTimeout(100);
            width = await getWidth();
          }
          assert(width <= 375, `it is ${width} wide on a phone`);
          assertEquals(problems, []);
          await page.close();
        });
      }

      await t.step("the editor completes, checks and runs code", async () => {
        const { page, problems } = await open(browser, `${address}playground/`);
        const editor = page.locator(".monaco-editor").first();
        await editor.waitFor();
        await editor.click();
        await page.keyboard.press("ControlOrMeta+A");
        await page.keyboard.press("Delete");
        await page.keyboard.type(
          'import { createType } from "@sachitv/avro-typescript";\n' +
            'const int = createType("int");\nint.toSy',
        );
        await page.keyboard.press("Control+Space");
        await page.locator(".suggest-widget .monaco-list-row", {
          hasText: "toSyncBuffer",
        }).first().waitFor();
        await page.keyboard.press("Escape");
        // A mistake is marked when the types are there.
        await page.locator(".squiggly-error").first().waitFor();

        await page.keyboard.press("ControlOrMeta+A");
        await page.keyboard.press("Delete");
        await page.evaluate(() => {
          // Without the brackets that the editor adds while typing.
          location.hash = "#code=" + btoa(
            'import { createType } from "@sachitv/avro-typescript";\n' +
              'console.log(createType("int").isValid(1));\n' +
              "const wrong: string = 1;\n",
          );
        });
        await page.reload();
        await page.locator(".squiggly-error").first().waitFor();
        assertEquals(await run(page, 0), "true\n");

        const status = page.locator(".status");
        assertMatch((await status.textContent())!, /, with 1 type error$/);
        const names = await page.locator("#choice option").evaluateAll((all) =>
          all.map((option) => (option as HTMLOptionElement).value)
        );
        assert(names.length > 20);
        for (const name of names) {
          await page.locator("#choice").selectOption(name);
          assertEquals(await run(page, 0), await readOutput(name));
          assertMatch((await status.textContent())!, / ms$/, name);
        }
        assertEquals(problems, []);
        await page.close();
      });

      await t.step("code that never ends can be stopped", async () => {
        const { page } = await open(
          browser,
          `${address}playground/#code=${btoa('console.log("a");for(;;);')}`,
        );
        await page.locator(".monaco-editor").first().waitFor();
        await page.locator(".run").click();
        await page.locator(".run", { hasText: "Stop" }).click();
        await page.locator(".status", { hasText: /^Stopped$/ }).waitFor();
        await page.close();
      });

      await t.step("switching an example stops the previous run", async () => {
        const code =
          'console.log("Old run started"); await new Promise<void>(() => {});';
        const { page } = await open(
          browser,
          `${address}playground/#code=${btoa(code)}`,
        );
        await page.locator(".monaco-editor").first().waitFor();
        await page.locator(".run").click();
        await page.locator(".output", { hasText: "Old run started" }).waitFor();
        await page.locator("#choice").selectOption("rpc_open_connection");
        assertEquals(await page.locator(".run").textContent(), "Run");
        assertEquals(await page.locator(".status").textContent(), "Output");
        assertEquals(
          await run(page, 0),
          await readOutput("rpc_open_connection"),
        );
        await page.close();
      });
    } finally {
      await browser.close();
      await server.shutdown();
    }
  });
}
