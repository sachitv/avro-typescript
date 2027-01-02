import { createType, RecordResolverCache } from "@sachitv/avro-typescript";

const fields = [{ name: "id", type: "int" }];
const writer = createType({ type: "record", name: "a.User", fields });
const bytes = new Uint8Array(writer.toSyncBuffer({ id: 1 }));

const renamed = createType({ type: "record", name: "b.User", fields });
try {
  renamed.createResolver(writer);
} catch {
  console.log("b.User does not read a.User");
}

// Either name the old one as an alias:
const aliased = createType({
  type: "record",
  name: "b.User",
  aliases: ["a.User"],
  fields,
});
console.log(aliased.createResolver(writer).fromBytes(bytes));

// Or leave the namespaces out of it:
const cache = new RecordResolverCache({ ignoreNamespaces: true });
console.log(renamed.createResolver(writer, cache).fromBytes(bytes));
