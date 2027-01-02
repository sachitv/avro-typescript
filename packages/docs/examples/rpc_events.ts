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
catalog.on("lookup", () => "Sample item");

function logEvents(name: string, endpoint: EventTarget): void {
  endpoint.addEventListener("handshake", (event) => {
    const { response } = (event as CustomEvent).detail;
    console.log(name, "handshake", response.match);
  });
  endpoint.addEventListener("error", (event) => {
    console.log(name, "error", (event as ErrorEvent).error);
  });
  endpoint.addEventListener("eot", (event) => {
    console.log(
      name,
      "closed, pending:",
      (event as CustomEvent).detail.pending,
    );
  });
}

const pair = createInMemoryTransportPair();
const client = await pair.clientFactory();
const listener = catalog.createListener(await pair.accept(), {
  mode: "stateful",
});
logEvents("server", listener);
const emitter = catalog.createEmitter(client);
logEvents("client", emitter);

console.log(await catalog.emit("lookup", { sku: "ABC-123" }, emitter));
await emitter.close();
await listener.waitForClose();
