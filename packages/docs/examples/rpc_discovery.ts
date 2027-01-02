import {
  createFetchHandler,
  createFetchTransport,
  discoverProtocol,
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
const handler = createFetchHandler(catalog);

const found = await discoverProtocol(
  createFetchTransport("https://example.com/rpc", {
    fetch: (input, init) => handler(new Request(input, init)),
  }),
  { requestTimeout: 10_000 },
);
console.log(found.getName(), found.getMessageNames());
