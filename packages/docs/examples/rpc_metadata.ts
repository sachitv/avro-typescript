import {
  createFetchHandler,
  createFetchTransport,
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

catalog.on("lookup", (_request, _listener, context) => {
  console.log("trace", context.metadata.get("trace"));
  context.responseMetadata.set("cost", new Uint8Array([2]));
  return "Sample item";
});

const handler = createFetchHandler(catalog);
const emitter = catalog.createEmitter(
  createFetchTransport("https://example.com/rpc", {
    fetch: (input, init) => handler(new Request(input, init)),
  }),
);

await catalog.emit("lookup", { sku: "ABC-123" }, emitter, {
  metadata: { trace: new Uint8Array([1]) },
  onMetadata: (metadata) => console.log("cost", metadata.get("cost")),
});
