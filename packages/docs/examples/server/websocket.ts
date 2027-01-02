import { createWebSocketDuplex, Protocol } from "@sachitv/avro-typescript";

const catalog = Protocol.create({
  protocol: "Catalog",
  namespace: "org.example",
  messages: {
    lookup: {
      request: [{ name: "sku", type: "string" }],
      response: "string",
    },
  },
});
catalog.on("lookup", (request) => `Item ${(request as { sku: string }).sku}`);

const server = Deno.serve({ port: 0, onListen: () => {} }, (request) => {
  const { socket, response } = Deno.upgradeWebSocket(request);
  const listener = catalog.createListener(createWebSocketDuplex(socket), {
    mode: "stateful",
  });
  listener.addEventListener("error", console.error);
  return response;
});

const emitter = catalog.createEmitter(
  createWebSocketDuplex(new WebSocket(`ws://localhost:${server.addr.port}`), {
    connectTimeoutMs: 10_000,
  }),
  { requestTimeout: 10_000 },
);
const items = await Promise.all([
  catalog.emit("lookup", { sku: "ABC-123" }, emitter),
  catalog.emit("lookup", { sku: "ABC-124" }, emitter),
]);
console.log(items);
await emitter.close();
await server.shutdown();
