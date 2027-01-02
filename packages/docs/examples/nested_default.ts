import { createType } from "@sachitv/avro-typescript";

const shape = createType({
  type: "record",
  name: "Shape",
  fields: [{
    name: "position",
    type: {
      type: "record",
      name: "Position",
      fields: [
        { name: "x", type: "int" },
        { name: "y", type: "int", default: 0 },
      ],
    },
    default: { x: 1 },
  }],
});

console.log(shape.fromSyncBuffer(shape.toSyncBuffer({})));
