import { createType } from "@sachitv/avro-typescript";

const writer = createType({
  type: "record",
  name: "User",
  fields: [{ name: "id", type: "int" }],
});
const reader = createType({
  type: "record",
  name: "User",
  fields: [
    { name: "id", type: "long" },
    { name: "active", type: "boolean", default: true },
  ],
});

// Keep the resolver: making one takes much longer than reading a value.
const resolver = reader.createResolver(writer);
const bytes = new Uint8Array(writer.toSyncBuffer({ id: 1 }));

console.log(resolver.fromBytes(bytes));
