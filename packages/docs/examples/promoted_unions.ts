import { createType, RecordResolverCache } from "@sachitv/avro-typescript";

const writer = createType("int");
const reader = createType(["float", "int"]);
const bytes = new Uint8Array(writer.toSyncBuffer(1));

console.log(reader.createResolver(writer).fromBytes(bytes));

const cache = new RecordResolverCache({ preferSameType: true });
console.log(reader.createResolver(writer, cache).fromBytes(bytes));

const date = { type: "int", logicalType: "date" } as const;
const dateWriter = createType(date);
const dateReader = createType(["long", date]);
const day = new Uint8Array(dateWriter.toSyncBuffer(1));
console.log(dateReader.createResolver(dateWriter).fromBytes(day));
