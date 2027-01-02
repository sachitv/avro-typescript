import {
  createType,
  SyncReadableTap,
  type Type,
} from "@sachitv/avro-typescript";

function readValues(type: Type, data: Uint8Array, count: number): unknown[] {
  // A tap takes an ArrayBuffer, so this copies the bytes that `data` views.
  const tap = new SyncReadableTap(new Uint8Array(data).buffer);
  return Array.from({ length: count }, () => type.readSync(tap));
}

const string = createType("string");
const data = new Uint8Array(64);
let end = 0;
for (const value of ["one", "two", "three"]) {
  end += string.encodeInto(value, data, end);
}

console.log(readValues(string, data.subarray(0, end), 3));
