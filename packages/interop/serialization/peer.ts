import process from "node:process";
import { spawn } from "node:child_process";
import { homedir } from "node:os";
import { createInterface } from "node:readline";
import { JAVA, JAVA_ARGUMENTS } from "../java.ts";

/** A program that answers each line with a line. */
export interface Peer {
  ask(line: string): Promise<string>;
  /** Whether it ended by itself, so that it cannot answer anything else. */
  hasEnded(): boolean;
  /** Lets it end. Fails if it does not do so soon, or with an error. */
  end(): Promise<void>;
  /** Ends it at once, also if it does not read its input. */
  kill(): void;
}

/** How long a program can take to end, in milliseconds. */
const TIME_TO_END = 10_000;

/** Starts such a program. */
export function startPeer(command: string, args: string[]): Peer {
  const peer = spawn(command, args, { stdio: ["pipe", "pipe", "inherit"] });
  const lines = createInterface({ input: peer.stdout })[Symbol.asyncIterator]();
  let hasEnded = false;
  const closed = new Promise<number | string | null>((resolve) =>
    peer.on("close", (code, signal) => resolve(code ?? signal))
  );
  // It has ended, which `ask` reports.
  peer.stdin.on("error", () => {});
  return {
    async ask(line: string): Promise<string> {
      peer.stdin.write(`${line}\n`);
      const { value, done } = await lines.next();
      if (done) {
        hasEnded = true;
        throw new Error(`${command} has ended.`);
      }
      return value;
    },
    hasEnded: () => hasEnded,
    async end() {
      peer.stdin.end();
      const timer = setTimeout(() => peer.kill("SIGKILL"), TIME_TO_END);
      const code = await closed;
      clearTimeout(timer);
      if (code !== 0) {
        throw new Error(`${command} has ended with ${code}.`);
      }
    },
    kill: () => peer.kill("SIGKILL"),
  };
}

/** The one of `deno task interop:install:python`, or another with avro. */
const PYTHON = process.env.PYTHON ??
  `${homedir()}/.cache/avro-typescript/python/bin/python`;

/** Apache's libraries. They need what DEVELOP.md says. */
export const PEERS = {
  java: () => startPeer(JAVA, [...JAVA_ARGUMENTS, "SerializationPeer"]),
  cpp: () =>
    startPeer("docker", [
      "run",
      "--rm",
      "--interactive",
      "--network=none",
      "--memory=2g",
      "avro-interop-cpp",
    ]),
  python: () => startPeer(PYTHON, ["python/peer.py"]),
};
