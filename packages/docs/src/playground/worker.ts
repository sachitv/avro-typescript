/*
 * Runs the code of one example, and sends back what it logs. It is a worker so
 * that the page can stop code that never ends.
 */
import { init, parse } from "es-module-lexer";
import { formatLog } from "./format.ts";

/** What the page sends. */
export interface RunRequest {
  /** JavaScript, as a module. */
  code: string;
  /** The address of each module that the code can import, by its name. */
  modules: Record<string, string>;
}

/** What the worker sends back. The last one is `done` or `error`. */
export type RunMessage =
  | { kind: "log"; text: string }
  | { kind: "done"; milliseconds: number }
  | { kind: "error"; text: string };

const send = (message: RunMessage) => postMessage(message);

/** Replaces the names of the modules with their addresses. */
function resolveImports({ code, modules }: RunRequest): string {
  let result = "";
  let position = 0;
  for (const found of parse(code)[0]) {
    if (found.type === "import-meta") {
      continue;
    }
    const { specifier: name, start, end } = found;
    if (name === undefined || /^https?:/.test(name)) {
      continue;
    }
    if (!Object.hasOwn(modules, name)) {
      throw new Error(
        `Cannot import "${name}" here, only ${Object.keys(modules).join(", ")}`,
      );
    }
    // The position of a dynamic import includes the quotes.
    const address = found.type === "dynamic"
      ? `"${modules[name]}"`
      : modules[name];
    result += code.slice(position, start) + address;
    position = end;
  }
  return result + code.slice(position);
}

self.onmessage = async ({ data }: MessageEvent<RunRequest>) => {
  for (const level of ["log", "info", "warn", "error", "debug"] as const) {
    console[level] = (...values: unknown[]) => {
      send({ kind: "log", text: formatLog(values) });
    };
  }
  try {
    await init;
    const blob = new Blob([resolveImports(data)], { type: "text/javascript" });
    const start = performance.now();
    await import(/* @vite-ignore */ URL.createObjectURL(blob));
    send({ kind: "done", milliseconds: performance.now() - start });
  } catch (error) {
    send({ kind: "error", text: formatLog([error]) });
  }
};
