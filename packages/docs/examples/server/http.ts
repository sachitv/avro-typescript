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
catalog.on("lookup", () => "Sample item");

const TOKEN = "secret";
const handler = createFetchHandler(catalog, {
  onError: (error) => console.error("RPC error", error),
});
const server = Deno.serve({ port: 0, onListen: () => {} }, (request) => {
  if (request.headers.get("authorization") !== TOKEN) {
    return new Response("Unauthorized", { status: 401 });
  }
  return handler(request);
});

const emitter = catalog.createEmitter(
  createFetchTransport(`http://localhost:${server.addr.port}/rpc`, {
    headers: { authorization: TOKEN },
  }),
);
console.log(await catalog.emit("lookup", { sku: "ABC-123" }, emitter));
await server.shutdown();
