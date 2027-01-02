/*
 * Calls between this library and the two others for JavaScript, avsc and
 * avro-js, over HTTP and over TCP connections that stay open:
 *
 *   deno task interop:js        the source, in Deno
 *   deno task interop:js:npm    the built npm package, in Node
 *
 * It fails if something does not work, and also if something works that
 * `expectedFailures` has: remove it there.
 */
import { Buffer } from "node:buffer";
import http from "node:http";
import process from "node:process";
import avroJs from "avro-js";
import avsc from "avsc";
import {
  connectSocket,
  createTcpServer,
  HOST,
  type Implementation,
  listen,
  ours,
  report,
  runPairs,
  TIMEOUT,
} from "./rpc_runner.ts";
import {
  CallError,
  type HandlerCall,
  SERVER_ERROR,
  type Values,
} from "./rpc_scenarios.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/** Makes the request of a client of avsc or avro-js. */
function post(port: number, onResponse: (response: Any) => void) {
  return http.request({
    host: HOST,
    port,
    method: "POST",
    headers: { "content-type": "avro/binary" },
  }).on("response", onResponse).on("error", report("request"));
}

/** What goes wrong on purpose in the scenarios, or because of a handshake. */
const AVSC_CLIENT_ERRORS = [
  "APPLICATION_ERROR",
  "NOT_IMPLEMENTED",
  "UNKNOWN_PROTOCOL",
];

const AVSC_VALUES: Values = {
  long: (value) => value,
  bytes: (value) => Buffer.from(value),
  map: (entries) => entries,
  // It only wraps the value when the type would not be clear without.
  union: (_branch, value) => value,
};
const AVRO_JS_VALUES: Values = {
  ...AVSC_VALUES,
  union: (branch, value) => ({ [branch]: value }),
};

const ofAvsc: Implementation = {
  errorText: SERVER_ERROR,
  serve(definition, transport, options) {
    const calls: HandlerCall[] = [];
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
      .onAll((r: Any, done: Any) => {
        calls.push(["all", r]);
        done(null, r);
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
    const listener = transport !== "HTTP"
      ? createTcpServer((socket) => server.createChannel(socket))
      : http.createServer((request, response) =>
        server.createChannel((done: Any) => {
          done(null, response);
          return request;
        })
      );
    return listen(listener, options, AVSC_VALUES, calls);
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
      values: AVSC_VALUES,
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
  serve(definition, transport, options) {
    const calls: HandlerCall[] = [];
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
      .on("all", ({ r }: Any, _: unknown, done: Any) => {
        calls.push(["all", r]);
        done(null, r);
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
    const accept = (transport: Any) => {
      protocol.createListener(transport)
        .on("error", report("avro-js server"));
    };
    const listener = transport === "TCP"
      ? createTcpServer(accept)
      : http.createServer((request, response) =>
        accept((done: Any) => {
          done(response);
          return request;
        })
      );
    return listen(listener, options, AVRO_JS_VALUES, calls);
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
      values: AVRO_JS_VALUES,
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

const isFine = await runPairs([
  {
    name: "ours -> ours",
    clients: ours,
    servers: ours,
    transports: ["HTTP", "TCP", "TCP with Netty framing"],
  },
  {
    name: "ours -> avsc",
    clients: ours,
    servers: ofAvsc,
    transports: ["HTTP", "TCP with Netty framing"],
  },
  {
    name: "avsc -> ours",
    clients: ofAvsc,
    servers: ours,
    transports: ["HTTP", "TCP with Netty framing"],
  },
  {
    name: "ours -> avro-js",
    clients: ours,
    servers: ofAvroJs,
    transports: ["HTTP", "TCP"],
  },
  {
    name: "avro-js -> ours",
    clients: ofAvroJs,
    servers: ours,
    transports: ["HTTP", "TCP"],
    // avro-js does not tell the server that a message is one-way, so that one
    // sends a response, which avro-js then does not expect. The call itself
    // works. It happens once, for the one call. The id of that follows.
    expectedEvent: ({ transport }) =>
      transport === "TCP" ? "avro-js client: orphan response: " : undefined,
  },
]);
process.exit(isFine ? 0 : 1);
