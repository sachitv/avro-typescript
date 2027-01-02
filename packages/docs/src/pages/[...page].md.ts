import type { APIRoute } from "astro";
import {
  getRoot,
  listPages,
  markdownBuildInfo,
  type Page,
  toMarkdown,
} from "../markdown.ts";

export async function getStaticPaths() {
  const pages = await listPages();
  return pages.map((page) => ({ params: { page: page.id }, props: { page } }));
}

export const GET: APIRoute<{ page: Page }> = ({ props, site }) =>
  new Response(
    `${toMarkdown(props.page, getRoot(site))}\n---\n\n${markdownBuildInfo}\n`,
    {
      headers: { "content-type": "text/markdown; charset=utf-8" },
    },
  );
