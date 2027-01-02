/*
 * Runs the programs in the guide for moving from avsc: each client with each server.
 * Every program has to print the same as the one for avsc.
 *
 *   deno task interop:guide     after `deno task npm:build`
 */
import { type ChildProcess, spawn } from "node:child_process";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import process from "node:process";

const LIBRARY = "@sachitv/avro-typescript";
const PORT = 8080;
const TIME_LIMIT = 15_000;
const FOLDER = new URL("./.guide/", import.meta.url);

const EXPECTED_CLIENT = (error: string) => `12\nno shoe\n${error}\n`;
const EXPECTED_SERVER = "log: hello\n";
/** What a client gets for an error that the message does not declare. */
const SERVERS = {
  "avsc_server.js": "the database is gone",
  "server.js": "internal error",
};
const CLIENTS = ["avsc_client.js", "client.js"];

/** Returns a port that is free now. */
function findPort(): Promise<number> {
  return new Promise((resolve) => {
    const server = net.createServer().listen(0, () => {
      const { port } = server.address() as net.AddressInfo;
      server.close(() => resolve(port));
    });
  });
}

/** Writes each program that begins with its name. Returns their names. */
async function writePrograms(port: number): Promise<string[]> {
  const guide = await readFile(
    new URL(
      "../docs/src/content/docs/reference/moving-from-avsc.md",
      import.meta.url,
    ),
    "utf8",
  );
  await mkdir(FOLDER, { recursive: true });
  const names: string[] = [];
  for (
    const [, code, name] of guide.matchAll(
      /```javascript\n(\/\/ (\w+\.js)\n.*?)```/gs,
    )
  ) {
    names.push(name);
    const text = code
      .replaceAll(`"${LIBRARY}"`, '"../../../npm/esm/mod.js"')
      .replaceAll(String(PORT), String(port));
    await writeFile(new URL(name, FOLDER), text);
  }
  return names;
}

/** Starts a program. Its output and errors are added up. */
function run(name: string) {
  const child = spawn(process.execPath, [name], {
    cwd: FOLDER,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const result = { output: "", errors: "" };
  child.stdout.on("data", (data) => result.output += data);
  child.stderr.on("data", (data) => result.errors += data);
  return { child, result };
}

/** Waits for the end of a program, and returns its code. */
function waitFor(child: ChildProcess): Promise<number | null> {
  const timer = setTimeout(() => child.kill("SIGKILL"), TIME_LIMIT);
  return new Promise((resolve) => {
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve(code);
    });
  });
}

/** Waits until something accepts connections. */
async function waitForPort(port: number): Promise<void> {
  const end = Date.now() + TIME_LIMIT;
  while (Date.now() < end) {
    const isOpen = await new Promise<boolean>((resolve) => {
      const socket = net.connect(port)
        .on("connect", () => {
          socket.destroy();
          resolve(true);
        })
        .on("error", () => resolve(false));
    });
    if (isOpen) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("The server does not start.");
}

let problems = 0;
function check(what: string, got: unknown, expected: unknown) {
  if (got !== expected) {
    problems++;
    console.log(`${what}:\n  got      ${JSON.stringify(got)}`);
    console.log(`  expected ${JSON.stringify(expected)}`);
  }
}

const port = await findPort();
const names = await writePrograms(port);
check(
  "programs",
  names.toSorted().join(),
  ["protocol.js", ...CLIENTS, ...Object.keys(SERVERS)].toSorted().join(),
);
for (const [serverName, error] of Object.entries(SERVERS)) {
  for (const clientName of CLIENTS) {
    const before = problems;
    const server = run(serverName);
    const serverEnd = waitFor(server.child);
    let client, code, isRunning;
    try {
      await waitForPort(port);
      client = run(clientName);
      code = await waitFor(client.child);
      // It must still run, as a server does not end by itself.
      isRunning = server.child.exitCode === null &&
        server.child.signalCode === null;
    } finally {
      server.child.kill();
      await serverEnd;
    }
    const pair = `${clientName} -> ${serverName}`;
    check(`${pair}, code`, code, 0);
    check(`${pair}, server is running`, isRunning, true);
    check(`${pair}, client`, client.result.output, EXPECTED_CLIENT(error));
    check(`${pair}, client errors`, client.result.errors, "");
    check(`${pair}, server`, server.result.output, EXPECTED_SERVER);
    console.log(`${pair}: ${problems === before ? "ok" : "FAILED"}`);
    if (problems > before) {
      console.log(server.result.errors);
    }
  }
}
await rm(FOLDER, { recursive: true });
process.exit(problems === 0 ? 0 : 1);
