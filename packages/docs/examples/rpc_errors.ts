import {
  createFetchHandler,
  createFetchTransport,
  Protocol,
  RpcError,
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

catalog.on("lookup", (request) => {
  const { sku } = request as { sku: string };
  if (sku === "sold-out") {
    throw new RpcError("string", "This item is sold out");
  }
  throw new Error("password of the database: hunter2");
});

for (const environment of ["production", "development"] as const) {
  const handler = createFetchHandler(catalog, {
    environment, // "production" is the default
    onError: (error) => console.log("server:", error.message),
  });
  const emitter = catalog.createEmitter(
    createFetchTransport("https://example.com/rpc", {
      fetch: (input, init) => handler(new Request(input, init)),
    }),
  );
  for (const sku of ["sold-out", "ABC-123"]) {
    try {
      await catalog.emit("lookup", { sku }, emitter);
    } catch (error) {
      console.log("client:", (error as RpcError).data);
    }
  }
}
