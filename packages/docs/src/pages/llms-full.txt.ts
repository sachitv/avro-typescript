import type { APIRoute } from "astro";
import {
  getRoot,
  listPages,
  markdownBuildInfo,
  toMarkdown,
} from "../markdown.ts";

/** All pages in one file, for agents. */
export const GET: APIRoute = async ({ site }) => {
  const pages = await listPages();
  const guides = pages.map((page) => toMarkdown(page, getRoot(site))).join(
    "\n---\n\n",
  );
  return new Response(
    `# Avro TypeScript guides\n\n${markdownBuildInfo}\n\n${guides}`,
  );
};
