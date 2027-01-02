/*
 * Calls between this library and the two others for JavaScript, avsc and
 * avro-js, over HTTP and over TCP connections that stay open:
 *
 *   deno task interop:js        the source, in Deno
 *   deno task interop:js:npm    the built npm package, in Node
 *
 * It fails if something does not work, and also if something works that
 * EXPECTED_FAILURES has: remove it there.
 */
import http from "node:http";
import net from "node:net";
import process from "node:process";
import { Readable, Writable } from "node:stream";
import avroJs from "avro-js";
import avsc from "avsc";
import {
  CallError,
  type Client,
  type HandlerCall,
  PROTOCOL,
  SCENARIOS,
  type Server,
  SERVER_ERROR,
  SERVER_PROTOCOLS,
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

type Transport = "HTTP" | "TCP" | "TCP with Netty framing";

// deno-lint-ignore no-explicit-any
type Any = any;

interface Implementation {
  /** What its clients get for an error that the message does not declare. */
  errorText: string;
  serve(
    protocol: Any,
    transport: Transport,
    calls: HandlerCall[],
    /** Only for ours: does not send the protocol to unknown clients. */
    exposeProtocol?: boolean,
  ): net.Server;
  connect(protocol: Any, transport: Transport, port: number): Promise<Client>;
}

/** Which scenarios are known to fail. */
const EXPECTED_FAILURES: Record<string, string[]> = {};
/**
 * avro-js does not tell the server that a message is one-way, so that one sends
 * a response, which avro-js then does not expect. The call itself works. It
 * happens once, for the one call. The id of that follows.
 */
const EXPECTED_EVENTS: Record<string, string> = {
  "avro-js -> ours, TCP": "avro-js client: orphan response: ",
};
const TIMEOUT = 2_000;
/** What our server reports for the message without a handler. */
const UNHANDLED = "unsupported message: unhandled";
const HOST = "127.0.0.1";

/** What else went wrong, such as the errors of a connection. */
let events: string[] = [];
const report = (from: string) => (error: unknown) => {
  const { message } = (error ?? {}) as Error;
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

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function connectSocket(port: number): net.Socket {
  return net.connect(port, HOST).setNoDelay(true).on("error", report("socket"));
}

function createTcpServer(accept: (socket: net.Socket) => void): net.Server {
  return net.createServer((socket) => {
    accept(socket.setNoDelay(true).on("error", report("server socket")));
  });
}

/** Makes the request of a client of avsc or avro-js. */
function post(port: number, onResponse: (response: Any) => void) {
  return http.request({
    host: HOST,
    port,
    method: "POST",
    headers: { "content-type": "avro/binary" },
  }).on("response", onResponse).on("error", report("request"));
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

const ours: Implementation = {
  errorText: "internal error",
  serve(definition, transport, calls, exposeProtocol) {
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
      return createTcpServer((socket) => {
        protocol.createListener(toDuplex(socket), {
          mode: "stateful",
          framing: framingOf(transport),
          exposeProtocol,
        })
          .addEventListener("error", (event) => onError(errorOf(event)));
      });
    }
    const handle = createFetchHandler(protocol, {
      onError,
      exposeProtocol,
    });
    return http.createServer(async (request, response) => {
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
  },
  async connect(definition, transport, port) {
    const protocol = Protocol.create(definition);
    const options = { requestTimeout: TIMEOUT };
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

/** What goes wrong on purpose in the scenarios, or because of a handshake. */
const AVSC_CLIENT_ERRORS = [
  "APPLICATION_ERROR",
  "NOT_IMPLEMENTED",
  "UNKNOWN_PROTOCOL",
];

const ofAvsc: Implementation = {
  errorText: SERVER_ERROR,
  serve(definition, transport, calls) {
    const server = (avsc as Any).Service.forProtocol(definition).createServer()
      .onEcho((r: Any, done: Any) => {
        calls.push(["echo", r]);
        if (r.s === "bad") {
          done({ code: 7 });
        } else if (r.s === "boom") {
          done(new Error(SERVER_ERROR));
        } else {
          done(null, r);
        }
      })
      .onSlow((ms: number, done: Any) => {
        calls.push(["slow", ms]);
        setTimeout(() => done(null, ms), ms);
      })
      .onNote((a: number) => {
        calls.push(["note", a]);
      });
    server.on("error", (error: Any) => {
      // It also has the errors that the clients get.
      if (!AVSC_CLIENT_ERRORS.includes(error.rpcCode)) {
        report("avsc server")(error);
      }
    });
    return transport !== "HTTP"
      ? createTcpServer((socket) => server.createChannel(socket))
      : http.createServer((request, response) =>
        server.createChannel((done: Any) => {
          done(null, response);
          return request;
        })
      );
  },
  async connect(definition, transport, port) {
    const client = (avsc as Any).Service.forProtocol(definition).createClient({
      timeout: TIMEOUT,
    });
    client.on("error", report("avsc client"));
    const channel = client.createChannel(
      transport !== "HTTP"
        ? connectSocket(port)
        : (done: Any) => post(port, (response) => done(null, response)),
    );
    channel.on("error", report("avsc channel"));
    return await Promise.resolve({
      call: (name, request) =>
        new Promise((resolve, reject) => {
          client[name](...Object.values(request), (error: Any, value: Any) => {
            if (!error) {
              resolve(value);
            } else if (error.code === 7) {
              reject(new CallError({ "n.Bad": { code: 7 } }));
            } else {
              reject(new CallError({ string: error.message }));
            }
          });
          if (name === "note") {
            resolve(undefined);
          }
        }),
      ping: () =>
        new Promise((resolve, reject) => {
          channel.ping(TIMEOUT, (error: Any) =>
            error ? reject(error) : resolve());
        }),
      close: () => channel.destroy(true),
    });
  },
};

const ofAvroJs: Implementation = {
  errorText: SERVER_ERROR,
  serve(definition, transport, calls) {
    const protocol = avroJs.parse(definition)
      .on("echo", ({ r }: Any, _: unknown, done: Any) => {
        calls.push(["echo", r]);
        if (r.s === "bad") {
          done({ "n.Bad": { code: 7 } });
        } else if (r.s === "boom") {
          done(new Error(SERVER_ERROR));
        } else {
          done(null, r);
        }
      })
      .on("slow", ({ ms }: Any, _: unknown, done: Any) => {
        calls.push(["slow", ms]);
        setTimeout(() => done(null, ms), ms);
      })
      .on("note", ({ a }: Any, _: unknown, done: Any) => {
        calls.push(["note", a]);
        // Only over HTTP.
        done?.(null, null);
      });
    const listen = (transport: Any) => {
      protocol.createListener(transport)
        .on("error", report("avro-js server"));
    };
    return transport === "TCP"
      ? createTcpServer(listen)
      : http.createServer((request, response) =>
        listen((done: Any) => {
          done(response);
          return request;
        })
      );
  },
  async connect(definition, transport, port) {
    const protocol = avroJs.parse(definition);
    const emitter = protocol.createEmitter(
      transport === "TCP"
        ? connectSocket(port)
        : (done: Any) => post(port, done),
      { timeout: TIMEOUT },
    );
    emitter.on("error", report("avro-js client"));
    return await Promise.resolve({
      call: (name, request) =>
        new Promise((resolve, reject) => {
          protocol.emit(name, request, emitter, (error: Any, value: Any) =>
            error ? reject(new CallError(error)) : resolve(value));
          if (name === "note") {
            resolve(undefined);
          }
        }),
      close: () => emitter.destroy(true),
    });
  },
};

async function listen(
  implementation: Implementation,
  protocol: unknown,
  transport: Transport,
  exposeProtocol: boolean,
): Promise<Server> {
  const calls: HandlerCall[] = [];
  const server = implementation.serve(
    protocol,
    transport,
    calls,
    exposeProtocol,
  );
  await new Promise<void>((resolve) => server.listen(0, HOST, resolve));
  const { port } = server.address() as net.AddressInfo;
  return { port, calls, close: () => server.close() };
}

/** Rejects if something never ends, also without an error of a client. */
function limit<T>(promise: Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("hangs")), 30_000);
    promise.then(resolve, reject).finally(() => clearTimeout(timer));
  });
}

const PAIRS: [string, Implementation, Implementation][] = [
  ["ours -> ours", ours, ours],
  ["ours -> avsc", ours, ofAvsc],
  ["avsc -> ours", ofAvsc, ours],
  ["ours -> avro-js", ours, ofAvroJs],
  ["avro-js -> ours", ofAvroJs, ours],
];

let problems = 0;
let passed = 0;
let expected = 0;
const TRANSPORTS = ["HTTP", "TCP", "TCP with Netty framing"] as const;
/** What each of the others has on a connection that stays open. */
const CONNECTIONS = new Map<Implementation, Transport>([
  [ofAvsc, "TCP with Netty framing"],
  [ofAvroJs, "TCP"],
]);
for (const transport of TRANSPORTS) {
  for (const [pair, clients, servers] of PAIRS) {
    const other = CONNECTIONS.get(clients) ?? CONNECTIONS.get(servers);
    if (transport !== "HTTP" && other && other !== transport) {
      continue;
    }
    const key = `${pair}, ${transport}`;
    const versions = Object.entries(SERVER_PROTOCOLS).flatMap((
      [version, definition],
    ) =>
      // Only our server can hide its protocol.
      (servers === ours ? [true, false] : [true]).map((exposeProtocol) => ({
        version: exposeProtocol ? version : `hidden ${version}`,
        definition,
        exposeProtocol,
      }))
    );
    for (const { version, definition, exposeProtocol } of versions) {
      events = [];
      // avro-js changes the definition that it gets.
      const server = await listen(
        servers,
        structuredClone(definition),
        transport,
        exposeProtocol,
      );
      const client = await clients.connect(
        structuredClone(PROTOCOL),
        transport,
        server.port,
      );
      const lines: string[] = [];
      for (const [name, run] of Object.entries(SCENARIOS)) {
        if (name === "ping" && !client.ping) {
          continue;
        }
        if (name === "discovery" && !(client.discover && exposeProtocol)) {
          continue;
        }
        // Those of a scenario that failed.
        server.calls.length = 0;
        // Only that framing has a small limit, and avro-js would take long.
        const canHaveMany = framingOf(transport) === "netty" && exposeProtocol;
        if (name === "many calls" && !canHaveMany) {
          continue;
        }
        const shouldFail = EXPECTED_FAILURES[key]?.includes(name) ?? false;
        const failure = await limit(
          run({
            client,
            server,
            protocol: definition,
            errorText: servers.errorText,
          }),
        ).then(() => undefined, (error) => String(error?.message ?? error));
        if (shouldFail !== (failure !== undefined)) {
          problems++;
          lines.push(`  ${name}: ${failure ?? "works, but should fail"}`);
        } else if (shouldFail) {
          expected++;
        } else {
          passed++;
        }
      }
      const unexpected = [...events];
      if (key in EXPECTED_EVENTS) {
        const index = events.findIndex((event) =>
          event.startsWith(EXPECTED_EVENTS[key])
        );
        if (index < 0) {
          unexpected.push(`missing event: ${EXPECTED_EVENTS[key]}`);
        } else {
          unexpected.splice(index, 1);
        }
      }
      if (unexpected.length > 0 && !(key in EXPECTED_FAILURES)) {
        problems++;
        lines.push(...unexpected.map((event) => `  ${event}`));
      }
      // Destroying a connection makes the other end report that it is gone.
      client.close();
      server.close();
      await sleep(20);
      const state = lines.length > 0
        ? "FAILED"
        : key in EXPECTED_FAILURES
        ? "fails as expected"
        : "ok";
      console.log(
        [`${key}, ${version} protocol: ${state}`, ...lines].join("\n"),
      );
    }
  }
}
console.log(
  `${passed} passed, ${expected} failed as expected, ${problems} problems`,
);
process.exit(problems > 0 ? 1 : 0);
