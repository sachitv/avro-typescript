# Moving RPC code from avsc

This is for services that were written with
[avsc](https://github.com/mtth/avsc) 5. You do not have to move both ends at
once: this library and avsc can call each other, over HTTP and over connections
that stay open.

CI runs the programs on this page, in each combination of the two clients and
the two servers. They are for Node.

## The protocol

It is the same for both:

```javascript
// protocol.js
export const PROTOCOL = {
  protocol: "Shop",
  namespace: "org.example",
  messages: {
    price: {
      request: [{ name: "item", type: "string" }],
      response: "long",
      errors: [{
        type: "error",
        name: "NotFound",
        fields: [{ name: "item", type: "string" }],
      }],
    },
    log: {
      request: [{ name: "text", type: "string" }],
      response: "null",
      "one-way": true,
    },
  },
};
```

## The server

With avsc:

```javascript
// avsc_server.js
import avsc from "avsc";
import net from "node:net";
import { PROTOCOL } from "./protocol.js";

const service = avsc.Service.forProtocol(PROTOCOL);
const server = service.createServer()
  .onPrice((item, done) => {
    if (item === "broken") {
      done(new Error("the database is gone"));
    } else if (item !== "book") {
      done({ item });
    } else {
      done(null, 12);
    }
  })
  .onLog((text) => console.log("log:", text));

net.createServer((socket) => {
  server.createChannel(socket.on("error", console.error));
}).listen(8080);
```

With this library:

```javascript
// server.js
import { Protocol, RpcError } from "@sachitv/avro-typescript";
import net from "node:net";
import { Readable, Writable } from "node:stream";
import { PROTOCOL } from "./protocol.js";

const options = { longEncoding: "number", wrapUnions: "auto" };
const protocol = Protocol.create(PROTOCOL, options)
  .on("price", ({ item }) => {
    if (item === "broken") {
      throw new Error("the database is gone");
    }
    if (item !== "book") {
      throw new RpcError("org.example.NotFound", { item });
    }
    return 12;
  })
  .on("log", ({ text }) => console.log("log:", text));

net.createServer((socket) => {
  socket.setNoDelay(true).on("error", console.error);
  const listener = protocol.createListener({
    readable: Readable.toWeb(socket),
    writable: Writable.toWeb(socket),
  }, { mode: "stateful", framing: "netty" });
  listener.addEventListener("error", ({ error, detail }) => {
    // It is in `error` from Node 25 on, and in `detail` before that.
    console.error((error ?? detail).message);
  });
}).listen(8080);
```

`framing: "netty"` is for connections to avsc that stay open. If both ends use
this library you can leave it out on both.

## The client

With avsc:

```javascript
// avsc_client.js
import avsc from "avsc";
import net from "node:net";
import { promisify } from "node:util";
import { PROTOCOL } from "./protocol.js";

const service = avsc.Service.forProtocol(PROTOCOL);
const client = service.createClient({
  buffering: true,
  transport: net.connect(8080).on("error", console.error),
});
const price = promisify(client.price.bind(client));

client.log("hello");
console.log(await price("book"));
for (const item of ["shoe", "broken"]) {
  try {
    await price(item);
  } catch (error) {
    console.log(error.item ? `no ${error.item}` : error.message);
  }
}
client.destroyChannels();
```

With this library:

```javascript
// client.js
import { Protocol, RpcError } from "@sachitv/avro-typescript";
import net from "node:net";
import { Readable, Writable } from "node:stream";
import { PROTOCOL } from "./protocol.js";

const options = { longEncoding: "number", wrapUnions: "auto" };
const protocol = Protocol.create(PROTOCOL, options);
const socket = net.connect(8080).setNoDelay(true);
const emitter = protocol.createEmitter({
  readable: Readable.toWeb(socket),
  writable: Writable.toWeb(socket),
}, { framing: "netty", requestTimeout: 10_000 });
const price = (item) => protocol.emit("price", { item }, emitter);

await protocol.emit("log", { text: "hello" }, emitter);
console.log(await price("book"));
for (const item of ["shoe", "broken"]) {
  try {
    await price(item);
  } catch (error) {
    if (!(error instanceof RpcError)) {
      throw error;
    }
    console.log(
      error.type === "org.example.NotFound"
        ? `no ${error.data.item}`
        : error.data,
    );
  }
}
await emitter.close();
```

If the connection fails, so do the calls, with its error. The socket needs no
handler for that.

Over HTTP, use `createFetchTransport(url)` in place of the streams, without
`framing`. The [README](./README.md#serving-over-http) has the server for that.

## What is different

| avsc                                                  | Here                                                                                                                                                      |
| ----------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Service.forProtocol(p)`                              | `Protocol.create(p)`                                                                                                                                      |
| `createServer().onPrice((item, done) => …)`           | `protocol.on("price", ({ item }) => …)`, which returns a value or a promise                                                                               |
| `server.createChannel(stream)`                        | `protocol.createListener(streams, { mode: "stateful", framing: "netty" })`                                                                                |
| `createClient({ transport })`                         | `protocol.createEmitter(streams, { framing: "netty" })`                                                                                                   |
| `buffering: true`                                     | Always so: calls wait for the connection                                                                                                                  |
| `client.price(item, callback)`                        | `await protocol.emit("price", { item }, emitter)`                                                                                                         |
| `createClient({ server })`, in memory                 | `const pair = createInMemoryTransportPair()`, `createEmitter(await pair.clientFactory())` and `createListener(await pair.accept(), { mode: "stateful" })` |
| A call ends after 10 seconds, or `timeout`            | No limit, unless you set `requestTimeout`, or a `signal` for one call                                                                                     |
| A handler can take as long as it wants                | 30 seconds for a request, and 10 MiB at most. Set `requestTimeout` and `maxRequestSize` of the listener                                                   |
| `done(error)` with an error that the message has      | `throw new RpcError(name, data)`, and the client gets an `RpcError` with its `type` and `data`                                                            |
| `done(error)` with another error sends its message    | The client only gets `internal error`. See [Errors](./README.md#errors) for `environment`                                                                 |
| `done(new Error(text))` for a text of your own        | `throw new RpcError("string", text)`                                                                                                                      |
| `discoverProtocol(transport, callback)`               | `await discoverProtocol(connect, { framing: "netty" })`, where `connect` returns a promise of a new pair of streams                                       |
| `channel.ping(timeout, callback)`                     | `await emitter.ping({ signal: AbortSignal.timeout(ms) })`                                                                                                 |
| `client.destroyChannels()`, which waits for the calls | `await emitter.close()`. `emitter.destroy()` does not wait                                                                                                |
| `client.use` and `server.use`                         | None. Put code around `emit` or a handler. [Metadata](./README.md#metadata) has the headers of a call                                                     |
| `scope`, several channels for a client, `objectMode`  | None. Use an emitter for each connection                                                                                                                  |

Values are different too:

|           | avsc                       | Here                                                                         |
| --------- | -------------------------- | ---------------------------------------------------------------------------- |
| `long`    | a number                   | a bigint. `longEncoding: "number"` gives numbers                             |
| `bytes`   | a `Buffer`                 | a `Uint8Array`                                                               |
| `map`     | an object                  | a `Map`                                                                      |
| Unions    | not wrapped if it is clear | in an object with the name of the type. `wrapUnions: "auto"` does as in avsc |
| `onPrice` | takes each parameter       | takes one object                                                             |
