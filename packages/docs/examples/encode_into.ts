import { createType } from "@sachitv/avro-typescript";

const int = createType("int");
const frame = new Uint8Array(64);
const headerSize = 5;

const length = int.encodeInto(42, frame, headerSize);
const body = frame.subarray(headerSize, headerSize + length);

console.log(length, int.fromBytes(body));
