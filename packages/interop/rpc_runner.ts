/*
 * Runs the scenarios in rpc_scenarios.ts for pairs of a client and a server,
 * and has the client and the server of this library.
 */
import { once } from "node:events";
import http from "node:http";
import net from "node:net";
import process from "node:process";
import { Readable, Writable } from "node:stream";
import {
  CallError,
  type Client,
  type HandlerCall,
  PROTOCOL,
  SCENARIOS,
  type Server,
  SERVER_ERROR,
  SERVER_PROTOCOLS,
  type Values,
} from "./rpc_scenarios.ts";

// The path is an argument, so that Node can load the package that was built.
const {
  createFetchHandler,
  createFetchTransport,
  discoverProtocol,
  Protocol,
  RpcError,
} = await import(
  new URL(process.argv[2] ?? "../../src/mod.ts", import.meta.url).href
) as typeof import("../../src/mod.ts");

/** What a client and a server are connected with. */
export type Transport = "HTTP" | "TCP" | "TCP with Netty framing";

// deno-lint-ignore no-explicit-any
type Any = any;

/** How to start a server. */
export interface ServerOptions {
  /** The port, or 0 for any that is free. */
  port: number;
  /** Only for ours: whether to send the protocol to unknown clients. */
  exposeProtocol: boolean;
}

/** A library that the scenarios can run with. */
export interface Implementation {
  /** What its clients get for an error that the message does not declare. */
  errorText: string;
  /** Whether its servers can keep their protocol to themselves. */
  canHide?: boolean;
  /** Starts a server with the handlers that the scenarios need. */
  serve(
    protocol: Any,
    transport: Transport,
    options: ServerOptions,
  ): Promise<Server>;
  /** Connects a client to a port of this computer. */
  connect(protocol: Any, transport: Transport, port: number): Promise<Client>;
}

/** A client and a server, and what is known not to work between them. */
export interface Pair {
  name: string;
  clients: Implementation;
  servers: Implementation;
  transports: readonly Transport[];
  /** Scenarios that fail, for the transports and protocols of the key. */
  expectedFailures?: (key: RunKey) => readonly string[];
  /** How the one event starts that always happens. */
  expectedEvent?: (key: RunKey) => string | undefined;
  /** What else can be reported when scenarios fail as expected. */
  eventsOfFailures?: RegExp;
}

/** One run of all scenarios. */
export interface RunKey {
  transport: Transport;
  /** Whether the server hides its protocol. */
  isHidden: boolean;
  /** Whether the server has a later version of the protocol. */
  isEvolved: boolean;
}

/** How long a call may take. */
export const TIMEOUT = 10_000;
/** Where all servers listen. */
export const HOST = "127.0.0.1";
/** What our server reports for the message without a handler. */
const UNHANDLED = "unsupported message: unhandled";

/** What else went wrong, such as the errors of a connection. */
let events: string[] = [];
/** Makes a function that notes what went wrong, and where. */
export const report = (from: string) => (error: unknown) => {
  const { message } = (error ?? {}) as Partial<Error>;
  events.push(`${from}: ${message ?? error}`);
};
process.on("uncaughtException", (error) => {
  // Deno's own adapter for sockets fails like this when one is closed.
  const isFromDeno = "Deno" in globalThis &&
    error.message === "Cannot read properties of undefined (reading 'error')" &&
    error.stack?.includes("node/internal/webstreams/adapters.js");
  if (!isFromDeno) {
    report("uncaught")(error);
  }
});
process.on("unhandledRejection", report("unhandled"));

/** Waits for some milliseconds. */
export const sleep = (ms: number) =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** Connects a socket to a port of this computer. */
export function connectSocket(port: number): net.Socket {
  return net.connect(port, HOST).setNoDelay(true).on("error", report("socket"));
}

/** Creates a server that passes on each connection. */
export function createTcpServer(
  accept: (socket: net.Socket) => void,
): net.Server {
  return net.createServer((socket) => {
    accept(socket.setNoDelay(true).on("error", report("server socket")));
  });
}

/** Starts a server of Node, for handlers that add their calls to an array. */
export async function listen(
  server: net.Server,
  { port }: ServerOptions,
  values: Values,
  calls: HandlerCall[],
): Promise<Server> {
  // This also fails if the port is taken.
  await once(server.listen(port, HOST), "listening");
  return {
    port: (server.address() as net.AddressInfo).port,
    values,
    takeCalls: () => Promise.resolve(calls.splice(0)),
    close() {
      server.close();
      if (server instanceof http.Server) {
        server.closeAllConnections();
      }
    },
  };
}

/** Node has no `ErrorEvent`, so the error is in another place there. */
const errorOf = (event: Any): Error => event.error ?? event.detail;

const toDuplex = (socket: net.Socket) =>
  ({
    readable: Readable.toWeb(socket),
    writable: Writable.toWeb(socket),
  }) as Any;

const framingOf = (transport: Transport) =>
  transport === "TCP with Netty framing" ? "netty" : "standard";

const OUR_VALUES: Values = {
  long: BigInt,
  bytes: (value) => new Uint8Array(value),
  map: (entries) => new Map(Object.entries(entries)),
  union: (branch, value) => ({ [branch]: value }),
};

/** This library. */
export const ours = createOurs();
/** This library with frames of 7 bytes, so that most values are in several. */
export const oursInSmallFrames = createOurs({ frameSize: 7 });

function createOurs(shared: { frameSize?: number } = {}): Implementation {
  return {
    errorText: "internal error",
    canHide: true,
    serve(definition, transport, options) {
      const { exposeProtocol } = options;
      const calls: HandlerCall[] = [];
      const protocol = Protocol.create(definition)
        .on("echo", (request: Any) => {
          calls.push(["echo", request.r]);
          if (request.r.s === "bad") {
            throw new RpcError("n.Bad", { code: 7 });
          }
          if (request.r.s === "boom") {
            throw new Error(SERVER_ERROR);
          }
          return request.r;
        })
        .on("all", ({ r }: Any) => {
          calls.push(["all", r]);
          return r;
        })
        .on("slow", async ({ ms }: Any) => {
          calls.push(["slow", ms]);
          await sleep(ms);
          return ms;
        })
        .on("note", ({ a }: Any) => {
          calls.push(["note", a]);
        });
      const onError = (error: Error) => {
        if (![SERVER_ERROR, UNHANDLED].includes(error.message)) {
          report("our server")(error);
        }
      };
      if (transport !== "HTTP") {
        const server = createTcpServer((socket) => {
          protocol.createListener(toDuplex(socket), {
            ...shared,
            mode: "stateful",
            framing: framingOf(transport),
            exposeProtocol,
          })
            .addEventListener("error", (event) => onError(errorOf(event)));
        });
        return listen(server, options, OUR_VALUES, calls);
      }
      const handle = createFetchHandler(protocol, {
        ...shared,
        onError,
        exposeProtocol,
      });
      const server = http.createServer(async (request, response) => {
        const answer = await handle(
          new Request(`http://${HOST}/`, {
            method: request.method,
            headers: request.headers as Record<string, string>,
            body: await Array.fromAsync(request).then(Buffer.concat),
          }),
        );
        response.writeHead(answer.status, Object.fromEntries(answer.headers));
        response.end(new Uint8Array(await answer.arrayBuffer()));
      });
      return listen(server, options, OUR_VALUES, calls);
    },
    async connect(definition, transport, port) {
      const protocol = Protocol.create(definition);
      const options = { ...shared, requestTimeout: TIMEOUT };
      const emitter = transport !== "HTTP"
        ? protocol.createEmitter(toDuplex(connectSocket(port)), {
          ...options,
          framing: framingOf(transport),
        })
        : protocol.createEmitter(
          createFetchTransport(`http://${HOST}:${port}/`),
          options,
        );
      emitter.addEventListener(
        "error",
        (event) => report("our client")(errorOf(event)),
      );
      return await Promise.resolve({
        values: OUR_VALUES,
        call: (name, request) =>
          protocol.emit(name, request, emitter).catch((error) => {
            throw error instanceof RpcError
              ? new CallError({ [error.type]: error.data })
              : error;
          }),
        ping: () => emitter.ping(),
        discover: async () => {
          const found = await discoverProtocol(
            transport === "HTTP"
              ? createFetchTransport(`http://${HOST}:${port}/`)
              : () =>
                // Destroyed afterwards, which the socket reports as an error.
                Promise.resolve(
                  toDuplex(net.connect(port, HOST).on("error", () => {})),
                ),
            { framing: framingOf(transport) },
          );
          return found.toString();
        },
        close: () => emitter.close(),
      });
    },
  };
}

const HANGS = "hangs";

/** Rejects if something never ends, also without an error of a client. */
function limit<T>(promise: Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(HANGS)), 30_000);
    promise.then(resolve, reject).finally(() => clearTimeout(timer));
  });
}

/** What a run has to do, and how it went. */
interface Run {
  pair: Pair;
  key: RunKey;
  definition: { messages: object };
  counts: { passed: number; expected: number; problems: number };
}

/** Runs all scenarios for one server and one client. Returns what failed. */
async function runScenarios({ pair, key, definition, counts }: Run) {
  const { clients, servers } = pair;
  const { transport, isHidden } = key;
  events = [];
  // avro-js changes the definition that it gets.
  const serve = (protocol: unknown, port: number) =>
    servers.serve(structuredClone(protocol), transport, {
      port,
      exposeProtocol: !isHidden,
    });
  let server = await limit(serve(definition, 0));
  let client: Client;
  try {
    client = await limit(
      clients.connect(structuredClone(PROTOCOL), transport, server.port),
    );
  } catch (error) {
    await server.close();
    throw error;
  }
  const expectedFailures = pair.expectedFailures?.(key) ?? [];
  const expectedBefore = counts.expected;
  const lines: string[] = [];
  const scenarios = Object.entries(SCENARIOS);
  if (transport === "HTTP") {
    // The client and the new server remember other protocols of each other.
    scenarios.push(["server that starts again", async (context) => {
      const { same, evolved } = SERVER_PROTOCOLS;
      const protocol = context.protocol === same ? evolved : same;
      const { port } = server;
      await server.close();
      await sleep(200);
      server = await serve(protocol, port);
      await SCENARIOS.calls({ ...context, server, protocol });
    }]);
  }
  for (const [name, run] of scenarios) {
    // Only that framing has a small limit, and avro-js would take long.
    const canHaveMany = framingOf(transport) === "netty" && !isHidden;
    if (
      name === "ping" && !client.ping ||
      name === "discovery" && (!client.discover || isHidden) ||
      name === "many calls" && !canHaveMany
    ) {
      continue;
    }
    // Those of a scenario that failed.
    const failure = await limit(
      server.takeCalls().then(() =>
        run({
          client,
          server,
          protocol: definition,
          errorText: servers.errorText,
        })
      ),
    ).then(() => undefined, (error) => String(error?.message ?? error));
    if (expectedFailures.includes(name) !== (failure !== undefined)) {
      counts.problems++;
      lines.push(`  ${name}: ${failure ?? "works, but should fail"}`);
      if (failure === HANGS) {
        // The others would only wait for the same.
        break;
      }
    } else if (failure !== undefined) {
      counts.expected++;
    } else {
      counts.passed++;
    }
  }
  const hasFailed = counts.expected > expectedBefore;
  const unexpected = events.filter((event) =>
    !(hasFailed && pair.eventsOfFailures?.test(event))
  );
  const expectedEvent = pair.expectedEvent?.(key);
  if (expectedEvent !== undefined) {
    const index = unexpected.findIndex((event) =>
      event.startsWith(expectedEvent)
    );
    if (index < 0) {
      unexpected.push(`missing event: ${expectedEvent}`);
    } else {
      unexpected.splice(index, 1);
    }
  }
  if (unexpected.length > 0) {
    counts.problems++;
    lines.push(...unexpected.map((event) => `  ${event}`));
  }
  // Destroying a connection makes the other end report that it is gone.
  for (const end of [client, server]) {
    await limit(Promise.resolve(end.close())).catch((error) => {
      counts.problems++;
      lines.push(`  closing: ${error.message}`);
    });
  }
  await sleep(20);
  return { lines, isExpected: hasFailed };
}

/** Runs all scenarios for each pair. Returns whether all went as expected. */
export async function runPairs(pairs: readonly Pair[]): Promise<boolean> {
  const counts = { passed: 0, expected: 0, problems: 0 };
  for (const pair of pairs) {
    for (const transport of pair.transports) {
      for (const [version, definition] of Object.entries(SERVER_PROTOCOLS)) {
        // Only our server can hide its protocol.
        for (
          const isHidden of pair.servers.canHide ? [false, true] : [false]
        ) {
          const isEvolved = version === "evolved";
          const key = { transport, isHidden, isEvolved };
          const { lines, isExpected } = await runScenarios({
            pair,
            key,
            definition,
            counts,
          }).catch((error) => {
            counts.problems++;
            return { lines: [`  does not start: ${error}`], isExpected: false };
          });
          const state = lines.length > 0
            ? "FAILED"
            : isExpected
            ? "fails as expected"
            : "ok";
          const server = `${isHidden ? "hidden " : ""}${version} protocol`;
          console.log(
            [`${pair.name}, ${transport}, ${server}: ${state}`, ...lines]
              .join("\n"),
          );
        }
      }
    }
  }
  console.log(
    `${counts.passed} passed, ${counts.expected} failed as expected, ` +
      `${counts.problems} problems`,
  );
  return counts.problems === 0;
}
