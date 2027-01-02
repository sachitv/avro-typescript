import type { APIRoute } from "astro";
import {
  getMarkdownUrl,
  getRoot,
  listSections,
  markdownBuildInfo,
} from "../markdown.ts";

/** An index for agents, see https://llmstxt.org. */
export const GET: APIRoute = async ({ site }) => {
  const root = getRoot(site);
  const sections = (await listSections()).map(({ label, pages }) => {
    const lines = pages.map(({ id, data }) =>
      `- [${data.title}](${getMarkdownUrl(id, root)}): ${data.description}`
    );
    return `## ${label}\n\n${lines.join("\n")}`;
  });
  return new Response(`# Avro TypeScript

> Reads and writes Apache Avro data, and calls services over Avro RPC, in Deno, Node.js, Bun and browsers. It has no dependencies. The package is \`@sachitv/avro-typescript\` on JSR.

${markdownBuildInfo}

Every program in these guides runs in CI. Browser examples also run through the playground's TypeScript compiler. A \`long\` defaults to a bigint; \`longEncoding: "number"\` requires safe integers. Unions are wrapped by default; \`wrapUnions: "auto"\` unwraps only unambiguous unions. Start with [For agents](${
    getMarkdownUrl("reference/for-agents", root)
  }) for an API and compatibility checklist.

${sections.join("\n\n")}

## Everything in one file

- [All guides](${root}llms-full.txt): the same guides, one after another

## Optional

- [API on JSR](https://jsr.io/@sachitv/avro-typescript/doc): every exported class, function and type
- [Source](https://github.com/sachitv/avro-typescript): the repository
`);
};
