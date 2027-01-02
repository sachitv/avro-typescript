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

catalog.on("lookup", async (_request, _listener, { signal }) => {
  // Something slow that stops when the time for the request is over.
  await new Promise((resolve, reject) => {
    const timer = setTimeout(resolve, 5_000);
    signal.addEventListener("abort", () => {
      clearTimeout(timer);
      reject(signal.reason);
    });
  });
  return "Sample item";
});

const handler = createFetchHandler(catalog, { requestTimeout: 300 });
const emitter = catalog.createEmitter(
  createFetchTransport("https://example.com/rpc", {
    fetch: (input, init) => handler(new Request(input, init)),
  }),
  { requestTimeout: 2_000 }, // for all calls
);

try {
  await catalog.emit("lookup", { sku: "ABC-123" }, emitter, {
    signal: AbortSignal.timeout(50), // for this one
  });
} catch (error) {
  console.log((error as Error).name);
}
