/** The sections of the site with their pages, in the order of the sidebar. */
export const SECTIONS = [
  { label: "Start here", pages: ["start/quickstart", "start/installation"] },
  {
    label: "Schemas and values",
    pages: [
      "schemas/types",
      "schemas/unions",
      "schemas/numbers",
      "schemas/logical-types",
      "schemas/defaults",
      "schemas/evolution",
    ],
  },
  {
    label: "Files",
    pages: [
      "files/reading",
      "files/writing",
      "files/limits",
      "files/custom-storage",
    ],
  },
  {
    label: "RPC",
    pages: [
      "rpc/calls",
      "rpc/http",
      "rpc/connections",
      "rpc/errors-and-time-limits",
      "rpc/metadata-and-events",
      "rpc/versions",
      "rpc/other-libraries",
      "rpc/wire-format",
    ],
  },
  {
    label: "Reference",
    pages: [
      "reference/sync-and-async",
      "reference/specification",
      "reference/moving-from-avsc",
      "reference/benchmarks",
      "reference/for-agents",
    ],
  },
];
