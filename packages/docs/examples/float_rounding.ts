import { createType } from "@sachitv/avro-typescript";

const float = createType("float");
const double = createType("double");

console.log(float.fromSyncBuffer(float.toSyncBuffer(0.1)));
console.log(Math.fround(0.1));
console.log(float.fromSyncBuffer(float.toSyncBuffer(1e300)));
console.log(double.fromSyncBuffer(double.toSyncBuffer(0.1)));
