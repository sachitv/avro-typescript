import { createType } from "@sachitv/avro-typescript";

const order = createType({
  type: "record",
  name: "Order",
  fields: [
    { name: "id", type: { type: "string", logicalType: "uuid" } },
    { name: "placed", type: { type: "long", logicalType: "timestamp-millis" } },
    { name: "due", type: { type: "int", logicalType: "date" } },
    {
      name: "total",
      type: { type: "bytes", logicalType: "decimal", precision: 9, scale: 2 },
    },
    {
      name: "warranty",
      type: {
        type: "fixed",
        name: "Warranty",
        size: 12,
        logicalType: "duration",
      },
    },
  ],
});

const buffer = order.toSyncBuffer({
  id: "018f4e2a-7c1b-7def-8a3b-0123456789ab",
  placed: new Date("2027-01-02T03:04:05.678Z"),
  due: 20_820, // days since 1970
  total: 12_345n, // 123.45, as the scale is 2
  warranty: { months: 24, days: 0, millis: 0 },
});

console.log(order.fromSyncBuffer(buffer));
