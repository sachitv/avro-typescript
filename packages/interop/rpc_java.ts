/*
 * Calls between this library and Apache's library for Java, over HTTP and over
 * TCP connections that stay open. It needs a JDK (21 or later) and Maven:
 *
 *   deno task interop:java
 *
 * It fails if something does not work, and also if something works that
 * `expectedFailures` has: remove it there.
 */
import { spawn } from "node:child_process";
import process from "node:process";
import { createInterface } from "node:readline";
import {
  type Implementation,
  ours,
  oursInSmallFrames,
  report,
  type RunKey,
  runPairs,
  type Transport,
} from "./rpc_runner.ts";
import {
  CallError,
  type HandlerCall,
  SCENARIOS,
  SERVER_ERROR,
  type Values,
} from "./rpc_scenarios.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/** How long Java can take to start, and to end by itself, in milliseconds. */
const TIME_TO_START = 20_000;
const TIME_TO_END = 5_000;

const KINDS: Record<Transport, string> = {
  "HTTP": "HTTP",
  "TCP": "TCP",
  "TCP with Netty framing": "Netty",
};
const TRANSPORTS = Object.keys(KINDS) as Transport[];
const { JAVA_HOME } = process.env;
const JAVA = JAVA_HOME ? `${JAVA_HOME}/bin/java` : "java";
const JAVA_ARGUMENTS = [
  "-Dorg.slf4j.simpleLogger.defaultLogLevel=error",
  // Without it, Java refuses the classes of its own handshake.
  "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=org.apache.avro.ipc,java.lang",
  "-cp",
  "java/target/interop-1.jar:java/target/dependency/*",
  "RpcPeer",
];

/** Starts RpcPeer.java. Its first line has the port, and says it is ready. */
async function startPeer(
  kind: "serve" | "connect",
  protocol: unknown,
  transport: Transport,
  port: number,
  onLine: (line: Any) => void,
  onEnd: (error: Error) => void,
) {
  const peer = spawn(
    JAVA,
    [...JAVA_ARGUMENTS, kind, KINDS[transport], String(port)],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  let ended: Error | undefined;
  const write = (line: unknown) => {
    if (ended) {
      throw ended;
    }
    peer.stdin.write(`${JSON.stringify(line)}\n`);
  };
  // It can end while something is written, which "exit" reports.
  peer.stdin.on("error", () => {});
  // It can go on after an error, such as a handshake that failed.
  const reportLog = report("Java's log");
  createInterface({ input: peer.stderr }).on("line", (line) => {
    if (!line.startsWith("\tat ")) {
      reportLog(line);
    }
  });
  // After this, nothing can come from its log for the scenarios that follow.
  const closed = new Promise<void>((resolve) => peer.on("close", resolve));
  let isClosing = false;
  const startTimer = setTimeout(() => peer.kill("SIGKILL"), TIME_TO_START);
  const ready = await new Promise<{ port: number }>((resolve, reject) => {
    let isReady = false;
    peer.on("error", reject);
    peer.on("exit", (code) => {
      const error = ended = new Error(`Java ended with code ${code}`);
      reject(error);
      if (!isClosing) {
        report("Java")(error);
      }
      onEnd(error);
    });
    createInterface({ input: peer.stdout }).on("line", (text) => {
      const line = JSON.parse(text);
      if (isReady) {
        onLine(line);
      } else {
        isReady = true;
        resolve(line);
      }
    });
    write(protocol);
  }).finally(() => clearTimeout(startTimer));
  return {
    port: ready.port,
    write,
    async close() {
      isClosing = true;
      peer.stdin.end();
      const timer = setTimeout(() => peer.kill("SIGKILL"), TIME_TO_END);
      await closed;
      clearTimeout(timer);
    },
  };
}

/** As Avro's JSON encoding has them. */
const VALUES: Values = {
  long: (value) => value,
  bytes: (value) => String.fromCharCode(...value),
  map: (entries) => entries,
  union: (branch, value) => ({ [branch]: value }),
};

const ofJava: Implementation = {
  // It cannot write the exception as one of the declared errors.
  errorText: "org.apache.avro.AvroRuntimeException: Unknown datum type " +
    `java.lang.RuntimeException: java.lang.RuntimeException: ${SERVER_ERROR}`,
  async serve(definition, transport, { port }) {
    const calls: HandlerCall[] = [];
    const waiting: PromiseWithResolvers<void>[] = [];
    const peer = await startPeer(
      "serve",
      definition,
      transport,
      port,
      (line) => {
        if (line.call) {
          calls.push(line.call);
        } else {
          waiting.shift()!.resolve();
        }
      },
      (error) => waiting.splice(0).forEach(({ reject }) => reject(error)),
    );
    return {
      port: peer.port,
      values: VALUES,
      async takeCalls() {
        // Java prints a call before it responds, but that can arrive later.
        const flushed = Promise.withResolvers<void>();
        peer.write("flush");
        waiting.push(flushed);
        await flushed.promise;
        return calls.splice(0);
      },
      close: peer.close,
    };
  },
  async connect(definition, transport, port) {
    const waiting = new Map<number, PromiseWithResolvers<Any>>();
    let id = 0;
    const peer = await startPeer(
      "connect",
      definition,
      transport,
      port,
      (line) => {
        waiting.get(line.id)!.resolve(line);
        waiting.delete(line.id);
      },
      (error) => waiting.forEach(({ reject }) => reject(error)),
    );
    return {
      values: VALUES,
      async call(message, request) {
        const response = Promise.withResolvers<Any>();
        peer.write({ id: ++id, message, request });
        waiting.set(id, response);
        const { value, error, failure } = await response.promise;
        if (failure !== undefined) {
          throw new Error(failure);
        }
        if (error !== undefined) {
          throw new CallError(error);
        }
        return value;
      },
      close: peer.close,
    };
  },
};

/**
 * Java's client needs the protocol of the server in the first response, and
 * fails without it. So nothing works when our server hides it.
 */
const failWhenHidden = ({ isHidden }: RunKey): readonly string[] =>
  isHidden ? [...Object.keys(SCENARIOS), "server that starts again"] : [];

/** What Java logs then. */
const NO_SERVER_PROTOCOL = /^Java's log: .*getServerProtocol\(\)" is null$/;

const isFine = await runPairs([
  {
    name: "ours -> Java",
    clients: ours,
    servers: ofJava,
    transports: TRANSPORTS,
  },
  {
    name: "Java -> ours",
    clients: ofJava,
    servers: ours,
    transports: TRANSPORTS,
    expectedFailures: failWhenHidden,
    eventsOfFailures: NO_SERVER_PROTOCOL,
  },
  {
    name: "ours in frames of 7 bytes -> Java",
    clients: oursInSmallFrames,
    servers: ofJava,
    transports: ["HTTP", "TCP"],
  },
  {
    name: "Java -> ours in frames of 7 bytes",
    clients: ofJava,
    servers: oursInSmallFrames,
    transports: ["HTTP", "TCP"],
    expectedFailures: failWhenHidden,
    eventsOfFailures: NO_SERVER_PROTOCOL,
  },
]);
process.exit(isFine ? 0 : 1);
