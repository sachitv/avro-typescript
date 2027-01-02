import { decodeFramedMessage, frameMessage } from "@sachitv/avro-typescript";

const message = new Uint8Array(10_000).fill(7);
const framed = frameMessage(message, { frameSize: 4096 });

const { payload, nextOffset } = decodeFramedMessage(framed);
console.log(payload.length);
console.log(nextOffset === framed.length);
