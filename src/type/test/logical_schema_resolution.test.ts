import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * The Avro specification: "A logical type is always serialized using its
 * underlying Avro type so that values are encoded in exactly the same way as
 * the equivalent Avro type that does not have a `logicalType` attribute." And
 * under "Schema Resolution", schemas match if "both schemas have same primitive
 * type".
 *
 * It does not say what to do with two different logical types, so those are
 * refused: reading microseconds as milliseconds would give wrong values.
 */

const TIMESTAMP: SchemaLike = { type: "long", logicalType: "timestamp-millis" };
const DURATION: SchemaLike = {
  type: "fixed",
  name: "D",
  size: 12,
  logicalType: "duration",
};

function read(writer: SchemaLike, reader: SchemaLike, value: unknown): unknown {
  const writerType = createType(writer);
  return createType(reader).createResolver(writerType).readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

describe("reading a logical type without it", () => {
  const cases: [string, SchemaLike, SchemaLike, unknown, unknown][] = [
    ["a timestamp as a long", TIMESTAMP, "long", new Date(5), 5n],
    ["a timestamp as a double", TIMESTAMP, "double", new Date(5), 5],
    [
      "a decimal as bytes",
      { type: "bytes", logicalType: "decimal", precision: 4 },
      "bytes",
      1234n,
      new Uint8Array([4, 210]),
    ],
    [
      "a UUID as a string",
      { type: "string", logicalType: "uuid" },
      "string",
      "123e4567-e89b-42d3-a456-426614174000",
      "123e4567-e89b-42d3-a456-426614174000",
    ],
    [
      "a duration as a fixed",
      DURATION,
      { type: "fixed", name: "D", size: 12 },
      { months: 1, days: 2, millis: 3 },
      new Uint8Array([1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0]),
    ],
    ["a timestamp in a union", ["null", TIMESTAMP], ["null", "long"], {
      long: new Date(5),
    }, { long: 5n }],
  ];
  for (const [name, writer, reader, value, expected] of cases) {
    it(`reads ${name}`, () => {
      assertEquals(read(writer, reader, value), expected);
    });
  }

  it("works asynchronously", async () => {
    const writer = createType(TIMESTAMP);
    const tap = new ReadableTap(await writer.toBuffer(new Date(5)));
    assertEquals(await createType("long").createResolver(writer).read(tap), 5n);
  });

  it("still needs types that match", () => {
    assertThrows(
      () => createType("string").createResolver(createType(TIMESTAMP)),
      Error,
      "Schema evolution not supported",
    );
  });
});

/*
 * The Avro specification, for a reader's union: "The first schema in the
 * reader's union that matches the writer's schema is recursively resolved
 * against it." It does not say if logical types count when matching. This
 * library tries the same logical type first, so that data read with the schema
 * it was written with keeps its logical type.
 */
describe("reading a logical type into a union", () => {
  const DATE: SchemaLike = { type: "int", logicalType: "date" };
  const DECIMAL: SchemaLike = {
    type: "bytes",
    logicalType: "decimal",
    precision: 4,
  };
  const day = 1; // This library reads a date as its number of days.

  it("prefers the same logical type to an earlier plain type", () => {
    assertEquals(read(DATE, ["long", DATE], day), { int: day });
  });

  it("keeps the logical type when both schemas are the same union", () => {
    const union: SchemaLike = ["long", DATE];
    assertEquals(read(union, union, { int: day }), { int: day });
  });

  it("reads a decimal that is not valid text next to a string", () => {
    assertEquals(read(DECIMAL, ["string", DECIMAL], 255n), { bytes: 255n });
  });

  it("uses the first plain type that matches without the logical type", () => {
    assertEquals(read(DATE, ["string", "long", "double"], day), { long: 1n });
  });

  it("uses a plain type rather than a different logical type", () => {
    const timeMillis: SchemaLike = { type: "int", logicalType: "time-millis" };
    assertEquals(read(DATE, [timeMillis, "long"], day), { long: 1n });
  });

  it("keeps to the union's order for a plain type", () => {
    assertEquals(read("int", ["long", DATE], 1), { long: 1n });
  });

  it("works asynchronously", async () => {
    const writer = createType(DATE);
    const tap = new ReadableTap(await writer.toBuffer(day));
    assertEquals(
      await createType(["long", DATE]).createResolver(writer).read(tap),
      { int: day },
    );
  });
});

describe("reading a logical type as a different one", () => {
  const MICROS: SchemaLike = { type: "long", logicalType: "timestamp-micros" };

  it("is refused", () => {
    assertThrows(
      () => createType(MICROS).createResolver(createType(TIMESTAMP)),
      Error,
      "Schema evolution not supported between incompatible logical types.",
    );
  });

  it("is refused in a union", () => {
    assertThrows(
      () => createType(["null", MICROS]).createResolver(createType(TIMESTAMP)),
      Error,
      "Schema evolution not supported",
    );
  });
});
