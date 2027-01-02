import {
  createFetchHandler,
  createFetchTransport,
  Protocol,
  type ProtocolDefinition,
} from "@sachitv/avro-typescript";

const product = (...fields: unknown[]): ProtocolDefinition => ({
  protocol: "Catalog",
  messages: {
    lookup: {
      request: [{ name: "sku", type: "string" }],
      response: { type: "record", name: "Product", fields },
    },
  },
});
const name = { name: "name", type: "string" };
const stock = { name: "stock", type: "int", default: -1 };

// The server is still at the version without `stock`.
const server = Protocol.create(product(name));
server.on("lookup", () => ({ name: "Sample item" }));
const handler = createFetchHandler(server);

const client = Protocol.create(product(name, stock));
const emitter = client.createEmitter(
  createFetchTransport("https://example.com/rpc", {
    fetch: (input, init) => handler(new Request(input, init)),
  }),
);
console.log(await client.emit("lookup", { sku: "ABC-123" }, emitter));
