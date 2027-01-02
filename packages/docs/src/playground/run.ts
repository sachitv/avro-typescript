import type { RunMessage, RunRequest } from "./worker.ts";

/** How long an example may take. */
const TIME_LIMIT = 10_000;

/** How a run ended. */
export interface RunResult {
  ok: boolean;
  /** One line about it. */
  status: string;
}

/**
 * Runs JavaScript in a worker.
 *
 * @param code A module.
 * @param base The path of the site.
 * @param onLog Called with the text of each `console.log`.
 * @param signal Stops it.
 */
export function run(
  code: string,
  base: string,
  onLog: (text: string) => void,
  signal: AbortSignal,
): Promise<RunResult> {
  const stopped = { ok: false, status: "Stopped" };
  // It can be stopped while the code is compiled, before there is a listener.
  if (signal.aborted) {
    return Promise.resolve(stopped);
  }
  const folder = new URL(`${base.replace(/\/?$/, "/")}lib/`, location.href);
  const request: RunRequest = {
    code,
    modules: {
      "@sachitv/avro-typescript": new URL("avro-typescript.js", folder).href,
      "@sachitv/avro-typescript/no-codegen":
        new URL("no-codegen.js", folder).href,
    },
  };
  const worker = new Worker(new URL("./worker.ts", import.meta.url), {
    type: "module",
  });
  return new Promise<RunResult>((resolve) => {
    const timer = setTimeout(
      () => resolve({ ok: false, status: "Stopped after 10 seconds" }),
      TIME_LIMIT,
    );
    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      resolve(stopped);
    });
    worker.onerror = (event) => {
      resolve({ ok: false, status: event.message || "The worker failed" });
    };
    worker.onmessage = ({ data }: MessageEvent<RunMessage>) => {
      if (data.kind === "log") {
        onLog(data.text);
        return;
      }
      clearTimeout(timer);
      if (data.kind === "error") {
        onLog(data.text);
        resolve({ ok: false, status: "Failed in your browser" });
      } else {
        const time = Math.max(1, Math.round(data.milliseconds));
        resolve({ ok: true, status: `Ran in your browser in ${time} ms` });
      }
    };
    worker.postMessage(request);
  }).finally(() => worker.terminate());
}
