import { createType } from "@sachitv/avro-typescript";

const point = createType({
  type: "record",
  name: "Point",
  fields: [
    { name: "x", type: "int" },
    { name: "y", type: "int", default: 9 },
  ],
});

console.log(point.fromSyncBuffer(point.toSyncBuffer({ x: 1 })));
