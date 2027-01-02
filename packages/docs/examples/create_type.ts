import { createType } from "@sachitv/avro-typescript";

const event = createType({
  type: "record",
  name: "Event",
  namespace: "example",
  fields: [
    { name: "id", type: "long" },
    {
      name: "level",
      type: { type: "enum", name: "Level", symbols: ["LOW", "HIGH"] },
    },
    { name: "tags", type: { type: "array", items: "string" } },
    { name: "counts", type: { type: "map", values: "int" } },
  ],
});

const value = {
  id: 7n,
  level: "HIGH",
  tags: ["a", "b"],
  counts: new Map([["seen", 3]]),
};

console.log(event.isValid(value));
console.log(event.isValid({ ...value, level: "MEDIUM" }));
console.log(event.fromSyncBuffer(event.toSyncBuffer(value)));
