import { createType } from "@sachitv/avro-typescript";

const user = createType({
  type: "record",
  name: "User",
  fields: [
    { name: "id", type: "long" },
    { name: "name", type: "string" },
    { name: "email", type: ["null", "string"], default: null },
  ],
}, { longEncoding: "number", wrapUnions: "auto" });

const ada = { id: 1, name: "Ada", email: "ada@example.com" };
const bytes = new Uint8Array(user.toSyncBuffer(ada));

console.log(`${bytes.length} bytes, and ${JSON.stringify(ada).length} as JSON`);
console.log(user.fromBytes(bytes));
