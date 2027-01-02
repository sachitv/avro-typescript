import type { APIRoute } from "astro";
import { getRoot, listPages, toMarkdown } from "../markdown.ts";

/** All pages in one file, for agents. */
export const GET: APIRoute = async ({ site }) => {
  const pages = await listPages();
  return new Response(
    pages.map((page) => toMarkdown(page, getRoot(site))).join("\n---\n\n"),
  );
};
