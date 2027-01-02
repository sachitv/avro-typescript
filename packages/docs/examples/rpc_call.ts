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
      response: {
        type: "record",
        name: "Product",
        fields: [
          { name: "sku", type: "string" },
          { name: "name", type: "string" },
        ],
      },
      errors: [{
        type: "error",
        name: "NotFound",
        fields: [{ name: "sku", type: "string" }],
      }],
    },
  },
});

// Server: a function from a Request to a Response.
catalog.on("lookup", (request) => {
  const { sku } = request as { sku: string };
  if (sku !== "ABC-123") {
    throw new RpcError("org.example.NotFound", { sku });
  }
  return { sku, name: "Sample item" };
});
const handler = createFetchHandler(catalog);

// Client. Without `fetch`, it calls the address over the network.
const emitter = catalog.createEmitter(
  createFetchTransport("https://example.com/rpc", {
    fetch: (input, init) => handler(new Request(input, init)),
  }),
);

console.log(await catalog.emit("lookup", { sku: "ABC-123" }, emitter));
try {
  await catalog.emit("lookup", { sku: "unknown" }, emitter);
} catch (error) {
  if (error instanceof RpcError && error.type === "org.example.NotFound") {
    console.log("There is no", (error.data as { sku: string }).sku);
  } else {
    throw error;
  }
}
