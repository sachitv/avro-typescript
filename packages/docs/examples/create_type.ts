import { createType, ValidationError } from "@sachitv/avro-typescript";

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
const invalid = { ...value, level: "MEDIUM" };
console.log(event.isValid(invalid));
console.log(event.fromSyncBuffer(event.toSyncBuffer(value)));

try {
  event.toSyncBuffer(invalid);
} catch (error) {
  if (!(error instanceof ValidationError)) throw error;
  console.log(error.path.join("."), error.value);
}
