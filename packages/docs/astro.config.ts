import starlight from "@astrojs/starlight";
import type { AstroIntegration } from "astro";
import { defineConfig } from "astro/config";
import { readdir, readFile, writeFile } from "node:fs/promises";
import process from "node:process";
import { SECTIONS } from "./src/sections.ts";

const REPOSITORY = "https://github.com/sachitv/avro-typescript";

/**
 * What the sidebar has besides the pages of text. The API is a link, as
 * `deno doc --html` makes 2,422 files of 61 MB for it.
 */
const EXTRA: Record<string, { label: string; link: string }[]> = {
  "Start here": [{ label: "Playground", link: "/playground/" }],
  Reference: [{
    label: "API on JSR",
    link: "https://jsr.io/@sachitv/avro-typescript/doc",
  }],
};

/**
 * Where the site will be. GitHub Pages has it in a folder, such as
 * `DOCS_SITE=https://sachitv.github.io DOCS_BASE=/avro-typescript`.
 */
// CI passes an empty text for a pull request, which Astro refuses. Cloudflare
// builds previews with the same command as the site, so the branch tells them
// apart: the links of a preview have to stay in the preview.
const site = process.env.DOCS_SITE ||
  (process.env.CF_PAGES_BRANCH === "main"
    ? "https://avro-typescript.sachit.me"
    : undefined);
const base = (process.env.DOCS_BASE ?? "").replace(/\/$/, "");

/** Adds the base to the links in the pages, which Astro leaves as they are. */
const addBase: AstroIntegration = {
  name: "add-base",
  hooks: {
    "astro:build:done": async ({ dir }) => {
      if (base === "") {
        return;
      }
      for (const path of await readdir(dir, { recursive: true })) {
        if (!path.endsWith(".html")) {
          continue;
        }
        const html = await readFile(new URL(path, dir), "utf8");
        const result = html.replace(
          /(<a\b[^>]*\bhref=")(\/(?!\/)[^"]*)/g,
          (match, start, link) =>
            link === base || link.startsWith(`${base}/`) ||
              start.includes("data-other-version")
              ? match
              : start + base + link,
        );
        await writeFile(new URL(path, dir), result);
      }
    },
  },
};

export default defineConfig({
  site,
  base: base || undefined,
  trailingSlash: "always",
  integrations: [
    starlight({
      title: "Avro TypeScript",
      description:
        "Read and write Apache Avro data, and call services over Avro RPC, in Deno, Node.js, Bun and browsers.",
      social: [{ icon: "github", label: "GitHub", href: REPOSITORY }],
      editLink: { baseUrl: `${REPOSITORY}/edit/main/packages/docs/` },
      customCss: [
        "@fontsource-variable/ibm-plex-sans",
        "@fontsource/ibm-plex-mono/400.css",
        "@fontsource/ibm-plex-mono/600.css",
        "./src/styles/theme.css",
      ],
      components: {
        PageTitle: "./src/components/PageTitle.astro",
        Footer: "./src/components/Footer.astro",
        Sidebar: "./src/components/Sidebar.astro",
      },
      expressiveCode: {
        themes: ["github-dark", "github-light"],
        // github-light is below the contrast that WCAG AA asks for in places.
        minSyntaxHighlightingColorContrast: 5.5,
        styleOverrides: {
          borderRadius: "4px",
          codeFontFamily: "var(--sl-font-mono)",
          frames: {
            editorActiveTabBackground: "transparent",
            editorActiveTabIndicatorTopColor: "transparent",
            editorTabBarBackground: "var(--avro-raised)",
            shadowColor: "transparent",
          },
        },
      },
      sidebar: SECTIONS.map(({ label, pages }) => ({
        label,
        items: [...pages.map((slug) => ({ slug })), ...EXTRA[label] ?? []],
      })),
    }),
    addBase,
  ],
  vite: {
    worker: { format: "es" },
    // Vite does not look in workers for dependencies when it starts, so it found
    // this one at the first Run, and replaced its cache. All dev servers of this
    // folder share that, and one that was running answered 504 for the file:
    // "The worker failed". Listed here, the cache stays as it is.
    optimizeDeps: { include: ["es-module-lexer"] },
    build: { chunkSizeWarningLimit: 10_000 },
  },
});
