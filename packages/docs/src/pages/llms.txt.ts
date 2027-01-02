import type { APIRoute } from "astro";
import { getMarkdownUrl, getRoot, listSections } from "../markdown.ts";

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

Every program in these pages runs in CI, and its output is checked. By default a \`long\` is a bigint, and a value of a union is wrapped in an object with the name of its type. \`createType(schema, { longEncoding: "number", wrapUnions: "auto" })\` gives plain values.

${sections.join("\n\n")}

## Everything in one file

- [All pages](${root}llms-full.txt): the same pages, one after another

## Optional

- [API on JSR](https://jsr.io/@sachitv/avro-typescript/doc): every exported class, function and type
- [Source](https://github.com/sachitv/avro-typescript): the repository
`);
};
