import {
  createType,
  decodeCallResponseEnvelope,
  encodeCallResponse,
} from "@sachitv/avro-typescript";

const responseType = createType("string");
const errorType = createType(["string"]);

const encoded = await encodeCallResponse({
  metadata: new Map([["attempt", new Uint8Array([1])]]),
  isError: false,
  payload: "pong",
  responseType,
  errorType,
});

const envelope = await decodeCallResponseEnvelope(encoded, {
  expectHandshake: false,
});
const type = envelope.isError ? errorType : responseType;
console.log(await type.read(envelope.bodyTap));
