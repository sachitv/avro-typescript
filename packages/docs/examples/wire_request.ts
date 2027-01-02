import {
  createType,
  decodeCallRequestEnvelope,
  encodeCallRequest,
} from "@sachitv/avro-typescript";

const requestType = createType({
  type: "record",
  name: "PingRequest",
  fields: [{ name: "id", type: "long" }],
});

const encoded = await encodeCallRequest({
  metadata: { correlation: new Uint8Array([1]) },
  messageName: "ping",
  request: { id: 42n },
  requestType,
});

const envelope = await decodeCallRequestEnvelope(encoded, {
  expectHandshake: false,
});
console.log(envelope.messageName);
console.log(await requestType.read(envelope.bodyTap));
