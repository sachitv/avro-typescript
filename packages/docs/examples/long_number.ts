import { createType } from "@sachitv/avro-typescript";

const bigints = createType("long");
console.log(bigints.fromSyncBuffer(bigints.toSyncBuffer(1_700_000_000_000n)));

const numbers = createType("long", { longEncoding: "number" });
console.log(numbers.fromSyncBuffer(numbers.toSyncBuffer(1_700_000_000_000)));

// A number cannot hold this one exactly, so it is refused.
try {
  numbers.fromSyncBuffer(bigints.toSyncBuffer(2n ** 60n));
} catch (error) {
  console.log((error as Error).message);
}
