import { createType } from "@sachitv/avro-typescript";

const wrapped = createType(["null", "string"]);
console.log(wrapped.fromSyncBuffer(wrapped.toSyncBuffer({ string: "abc" })));

const plain = createType(["null", "string"], { wrapUnions: "auto" });
console.log(plain.fromSyncBuffer(plain.toSyncBuffer("abc")));

// Both types are numbers in JavaScript, so this one keeps its wrappers.
const numbers = createType(["int", "double"], { wrapUnions: "auto" });
console.log(numbers.fromSyncBuffer(numbers.toSyncBuffer({ double: 1 })));

try {
  createType(["int", "double"], { wrapUnions: "never" });
} catch (error) {
  console.log((error as Error).message);
}
