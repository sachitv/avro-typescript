import { Protocol } from "@sachitv/avro-typescript";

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

const server = Deno.listen({ port: 0 });
(async () => {
  for await (const connection of server) {
    connection.setNoDelay();
    catalog.createListener(connection, { mode: "stateful" });
  }
})();

const connection = await Deno.connect({ port: server.addr.port });
connection.setNoDelay();
const emitter = catalog.createEmitter(connection, { requestTimeout: 10_000 });

console.log(await catalog.emit("lookup", { sku: "ABC-123" }, emitter));
await emitter.close();
server.close();
