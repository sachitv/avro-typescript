/*
 * The pages as Markdown, for agents and for anyone who wants the text. Examples
 * and diagrams are put in as code.
 */
import { type CollectionEntry, getCollection } from "astro:content";
import buildInfo from "./.build-info.json";
import { getDiagram, getExample } from "./examples.ts";
import { SECTIONS } from "./sections.ts";

export type Page = CollectionEntry<"docs">;

/** The same source stamp as the HTML footer, as a Markdown blockquote. */
export const markdownBuildInfo = `> ${
  buildInfo.label.replace(/[\\`*_[\]<>]/g, "\\$&")
}`;

/** All pages in the sidebar, by section. */
export async function listSections(): Promise<
  { label: string; pages: Page[] }[]
> {
  const pages = new Map(
    (await getCollection("docs")).map((page) => [page.id, page]),
  );
  return SECTIONS.map(({ label, pages: ids }) => ({
    label,
    pages: ids.map((id) => pages.get(id)!),
  }));
}

/** The same in one list. */
export const listPages = async (): Promise<Page[]> =>
  (await listSections()).flatMap(({ pages }) => pages);

/** The address of a page as Markdown. */
export function getMarkdownUrl(id: string, root: string): string {
  return `${root}${id}.md`;
}

/** The address of the site, with a slash at the end. */
export function getRoot(site: URL | undefined): string {
  const base = import.meta.env.BASE_URL.replace(/\/?$/, "/");
  return site ? new URL(base, site).href : base;
}

function fence(language: string, text: string): string {
  return `\`\`\`${language}\n${text}\n\`\`\``;
}

/** Turns a page into Markdown without components. */
export function toMarkdown(page: Page, root: string): string {
  const body = (page.body ?? "")
    // Only remove MDX component imports at the start. Programs can import
    // modules inside their fenced code blocks.
    .replace(
      /^(?:\r?\n)*(?:import (?:Example|Diagram) from "[^"\r\n]+\.astro";\r?\n(?:\r?\n)*)+/,
      "",
    )
    .replace(/<Example\s+name="([^"]+)"[^>]*\/>/g, (_, name) => {
      const { code, output, runsInBrowser } = getExample(name);
      const runtime = runsInBrowser ? "" : "**Deno only**\n\n";
      return `${runtime}${fence("typescript", code)}\n\nOutput:\n\n${
        fence("text", output)
      }`;
    })
    .replace(
      /<Diagram\s+name="([^"]+)"[^>]*\/>/g,
      (_, name) => fence("mermaid", getDiagram(name).source),
    )
    // Links to other pages lead to their Markdown.
    .replace(
      /\]\(\/([\w-]+\/[\w-]+)\/(#[^)]*)?\)/g,
      (_, id, anchor = "") => `](${getMarkdownUrl(id, root)}${anchor})`,
    )
    .replace(/\]\(\/(?!\/)/g, `](${root}`)
    .trim();
  const { title, description } = page.data;
  return `# ${title}\n\n${description ? `> ${description}\n\n` : ""}${body}\n`;
}
