import { createType, RecordResolverCache } from "@sachitv/avro-typescript";

const writer = createType("int");
const reader = createType(["float", "int"]);
const bytes = new Uint8Array(writer.toSyncBuffer(1));

console.log(reader.createResolver(writer).fromBytes(bytes));

const cache = new RecordResolverCache({ preferSameType: true });
console.log(reader.createResolver(writer, cache).fromBytes(bytes));
