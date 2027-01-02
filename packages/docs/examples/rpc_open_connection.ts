import {
  createInMemoryTransportPair,
  Protocol,
} from "@sachitv/avro-typescript";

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

catalog.on("lookup", async (request) => {
  const { sku } = request as { sku: string };
  await new Promise((resolve) => setTimeout(resolve, sku === "slow" ? 50 : 0));
  return `Item ${sku}`;
});

// Two ends of a connection in memory, in place of a WebSocket or a socket.
const pair = createInMemoryTransportPair();
const client = await pair.clientFactory();
catalog.createListener(await pair.accept(), { mode: "stateful" });

const emitter = catalog.createEmitter(client);
await Promise.all(["slow", "fast"].map(async (sku) => {
  console.log(await catalog.emit("lookup", { sku }, emitter));
}));
await emitter.close();
console.log(emitter.destroyed);
