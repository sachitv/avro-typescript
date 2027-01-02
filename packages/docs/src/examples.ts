/* The programs in `examples/` and the diagrams in `diagrams/`, as text. */

const load = (files: Record<string, unknown>) =>
  new Map(
    Object.entries(files).map(([path, text]) => [
      path.replace(/^.*?\/(?:examples|diagrams)\//, "").replace(/\.\w+$/, ""),
      (text as string).trimEnd(),
    ]),
  );

const codes = load(
  import.meta.glob("../examples/**/*.ts", {
    query: "?raw",
    import: "default",
    eager: true,
  }),
);
const outputs = load(
  import.meta.glob("../examples/**/*.out", {
    query: "?raw",
    import: "default",
    eager: true,
  }),
);
const diagrams = load(
  import.meta.glob("../diagrams/*.mmd", {
    query: "?raw",
    import: "default",
    eager: true,
  }),
);

/** A program with what it logs. */
export interface Example {
  name: string;
  code: string;
  output: string;
  /** False for programs that start a server or use files. */
  runsInBrowser: boolean;
}

function get(texts: Map<string, string>, name: string): string {
  const text = texts.get(name);
  if (text === undefined) {
    throw new Error(`There is no "${name}"`);
  }
  return text;
}

export function getExample(name: string): Example {
  return {
    name,
    code: get(codes, name),
    output: get(outputs, name),
    runsInBrowser: !name.startsWith("server/"),
  };
}

export const listExamples = (): Example[] => [...codes.keys()].map(getExample);

export const getDiagram = (name: string): string => get(diagrams, name);
