import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncAvroReader } from "../../avro_reader_sync.ts";
import { AvroReader } from "../../avro_reader.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { ValidationError } from "../../schemas/error.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * The Avro specification, on unions: "Unions may not contain more than one
 * schema with the same type, except for the named types record, fixed and enum.
 * [...] two types with different names are permitted." And on the name of a
 * branch, under "JSON Encoding": "For Avro's named types (record, fixed or
 * enum) the user-specified name is used, for other types the type name is
 * used."
 *
 * A fixed with a logical type is still a fixed, so its own name is used.
 */

function decimal(name: string, attributes: object = {}): SchemaLike {
  return {
    type: "fixed",
    name,
    size: 8,
    logicalType: "decimal",
    precision: 10,
    scale: 2,
    ...attributes,
  } as SchemaLike;
}

function uuid(name: string): SchemaLike {
  return { type: "fixed", name, size: 16, logicalType: "uuid" };
}

function duration(name: string): SchemaLike {
  return { type: "fixed", name, size: 12, logicalType: "duration" };
}

const ID = "123e4567-e89b-42d3-a456-426614174000";
const SPAN = { months: 1, days: 2, millis: 3 };

/** The bytes of a decimal of 5 with a size of 8, as a JSON default. */
const FIVE = "\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0005";

describe("a union with logical types on fixed", () => {
  const cases: [string, SchemaLike, Record<string, unknown>][] = [
    ["the first of two decimals", [decimal("Price"), decimal("Tax")], {
      Price: 5n,
    }],
    ["the second of two decimals", [decimal("Price"), decimal("Tax")], {
      Tax: 5n,
    }],
    ["a decimal in a namespace", [decimal("a.b.Price"), decimal("a.b.Tax")], {
      "a.b.Price": 5n,
    }],
    ["the same short name twice", [decimal("a.Price"), decimal("b.Price")], {
      "b.Price": 5n,
    }],
    ["a UUID next to a decimal", [decimal("Price"), uuid("Id")], { Id: ID }],
    ["a duration next to a decimal", [duration("Span"), decimal("Price")], {
      Span: SPAN,
    }],
    ["one decimal and null", ["null", decimal("Price")], { Price: 5n }],
  ];
  for (const [name, schema, value] of cases) {
    it(`accepts ${name}`, () => {
      assertEquals(createType(schema).isValid(value), true);
    });

    it(`writes and reads ${name}`, async () => {
      const type = createType(schema);
      assertEquals(await type.fromBuffer(await type.toBuffer(value)), value);
    });

    it(`writes and reads ${name} synchronously`, () => {
      const type = createType(schema);
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    });

    it(`clones ${name}`, () => {
      assertEquals(createType(schema).cloneFromValue(value), value);
    });
  }

  const createTwo = () => createType([decimal("Price"), decimal("Tax")]);

  it("compares values of the same branch", () => {
    assertEquals(createTwo().compare({ Tax: 1n }, { Tax: 2n }), -1);
  });

  it("compares values of different branches by their position", () => {
    assertEquals(createTwo().compare({ Tax: 1n }, { Price: 2n }), 1);
  });

  it("matches the data of values", async () => {
    const two = createTwo();
    const tax = new ReadableTap(await two.toBuffer({ Tax: 1n }));
    const price = new ReadableTap(await two.toBuffer({ Price: 2n }));
    assertEquals(await two.match(tax, price), 1);
  });

  it("matches the data of values synchronously", () => {
    const two = createTwo();
    const tax = new SyncReadableTap(two.toSyncBuffer({ Tax: 1n }));
    const price = new SyncReadableTap(two.toSyncBuffer({ Price: 2n }));
    assertEquals(two.matchSync(tax, price), 1);
  });

  it("makes random values with these names", () => {
    const type = createType([decimal("Price")]);
    assertEquals(Object.keys(type.random() as object), ["Price"]);
  });

  it("refuses the short name of a type in a namespace", () => {
    const type = createType(["null", decimal("a.b.Price")]);
    assertEquals(type.isValid({ Price: 5n }), false);
  });

  it("refuses two branches with the same full name", () => {
    assertThrows(
      () => createType([decimal("a.Price"), decimal("a.Price")]),
      Error,
      "a.Price",
    );
  });

  it("refuses a logical type and a plain fixed with the same full name", () => {
    assertThrows(
      () =>
        createType([
          decimal("Price"),
          { type: "fixed", name: "Price", size: 8 },
        ]),
      Error,
      "Price",
    );
  });

  it("keeps the type name for a logical type on a primitive type", () => {
    const type = createType([
      "null",
      { type: "long", logicalType: "timestamp-millis" },
    ]);
    const value = { long: new Date(5) };
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });
});

describe("a union with a logical fixed inside another type", () => {
  // "Price" refers to the type that the first field defines.
  const schema: SchemaLike = {
    type: "record",
    name: "n.R",
    fields: [
      { name: "price", type: decimal("Price") },
      { name: "field", type: ["null", "Price"] },
      { name: "list", type: { type: "array", items: ["null", "Price"] } },
      { name: "map", type: { type: "map", values: ["Price", decimal("Tax")] } },
    ],
  };
  const value = {
    price: 1n,
    field: { "n.Price": 2n },
    list: [{ "n.Price": 3n }, null],
    map: new Map([["a", { "n.Tax": 4n }]]),
  };

  it("is written and read", async () => {
    const type = createType(schema);
    assertEquals(await type.fromBuffer(await type.toBuffer(value)), value);
  });

  it("is written and read synchronously", () => {
    const type = createType(schema);
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });
});

describe('the old name "fixed" for the only logical type on a fixed', () => {
  const type = createType(["null", decimal("a.b.Price")]);
  const old = { fixed: 5n };
  const current = { "a.b.Price": 5n };

  it("is valid", () => {
    assertEquals(type.isValid(old), true);
  });

  it("is written, and read back with the new name", async () => {
    assertEquals(await type.fromBuffer(await type.toBuffer(old)), current);
  });

  it("is written synchronously, and read back with the new name", () => {
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(old)), current);
  });

  it("is written without validation", async () => {
    const unchecked = createType(["null", decimal("a.b.Price")], {
      validate: false,
    });
    assertEquals(
      await unchecked.fromBuffer(await unchecked.toBuffer(old)),
      current,
    );
  });

  it("is written synchronously without validation", () => {
    const unchecked = createType(["null", decimal("a.b.Price")], {
      validate: false,
    });
    assertEquals(
      unchecked.fromSyncBuffer(unchecked.toSyncBuffer(old)),
      current,
    );
  });

  it("is cloned with the new name", () => {
    assertEquals(type.cloneFromValue(old), current);
  });

  it("is equal to the new name when compared", () => {
    assertEquals(type.compare(old, current), 0);
  });

  it("is refused together with the new name", () => {
    assertEquals(type.isValid({ ...old, ...current }), false);
  });

  it("is accepted for a UUID", () => {
    assertEquals(createType([uuid("Id")]).cloneFromValue({ fixed: ID }), {
      Id: ID,
    });
  });

  it("is accepted for a duration", () => {
    assertEquals(
      createType([duration("Span")]).cloneFromValue({ fixed: SPAN }),
      { Span: SPAN },
    );
  });

  it("is accepted next to a plain fixed with another name", () => {
    const union = createType([
      { type: "fixed", name: "Raw", size: 8 },
      decimal("Price"),
    ]);
    assertEquals(union.cloneFromValue(old), { Price: 5n });
  });
});

describe('the old name "fixed" when two branches are logical types on fixed', () => {
  const schema: SchemaLike = [decimal("Price"), uuid("Id")];
  const old = { fixed: 5n };

  it("is not valid", () => {
    assertEquals(createType(schema).isValid(old), false);
  });

  it("is not written", async () => {
    await assertRejects(
      () => createType(schema).toBuffer(old),
      ValidationError,
    );
  });

  it("is not written synchronously", () => {
    assertThrows(() => createType(schema).toSyncBuffer(old), ValidationError);
  });

  it("is not cloned", () => {
    assertThrows(() => createType(schema).cloneFromValue(old), ValidationError);
  });

  it("is not compared", () => {
    assertThrows(
      () => createType(schema).compare(old, { Price: 5n }),
      ValidationError,
    );
  });
});

describe('a branch that is really named "fixed"', () => {
  const schema: SchemaLike = [
    decimal("Price"),
    { type: "fixed", name: "fixed", size: 8 },
  ];
  const bytes = new Uint8Array([0, 0, 0, 0, 0, 0, 0, 5]);

  it("is the one that the name means", () => {
    const type = createType(schema);
    const value = { fixed: bytes };
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
  });

  it("does not let the name mean the logical type", () => {
    assertEquals(createType(schema).isValid({ fixed: 5n }), false);
  });

  it("can be a logical type itself, next to another one", () => {
    const union = createType([decimal("Price"), decimal("fixed")]);
    assertEquals(
      union.fromSyncBuffer(union.toSyncBuffer({ fixed: 5n })),
      { fixed: 5n },
    );
  });
});

/*
 * Versions up to 0.6.1 wrote the default of a union field wrapped in the name
 * of its branch, so the schemas in existing files can have it.
 */
describe("the default of a union field with a logical type on a fixed", () => {
  function getDefault(type: SchemaLike, defaultValue: unknown): unknown {
    const record = createType({
      type: "record",
      name: "R",
      fields: [{ name: "f", type, default: defaultValue }],
    }) as RecordType;
    return record.getField("f")!.getDefault();
  }

  it("can be the value alone, as the specification says", () => {
    assertEquals(getDefault([decimal("Price"), "null"], FIVE), { Price: 5n });
  });

  it("can be wrapped in the old name", () => {
    assertEquals(getDefault([decimal("Price"), "null"], { fixed: FIVE }), {
      Price: 5n,
    });
  });

  it("can be wrapped in the old name for a later branch", () => {
    assertEquals(getDefault(["null", decimal("a.b.Price")], { fixed: FIVE }), {
      "a.b.Price": 5n,
    });
  });

  it("can be wrapped in the old name inside an array", () => {
    const list = { type: "array", items: [decimal("Price"), "null"] };
    assertEquals(getDefault(list as SchemaLike, [{ fixed: FIVE }]), [
      { Price: 5n },
    ]);
  });

  it("cannot be wrapped in the old name when that is ambiguous", () => {
    assertThrows(
      () => getDefault([decimal("Price"), decimal("Tax")], { fixed: FIVE }),
      Error,
      "Invalid value",
    );
  });
});

describe("schema resolution of unions with logical types on fixed", () => {
  const cases: [string, SchemaLike, SchemaLike, unknown, unknown][] = [
    [
      "finds the branch by name when the order differs",
      [decimal("Price"), decimal("Tax")],
      [decimal("Tax"), decimal("Price")],
      { Price: 5n },
      { Price: 5n },
    ],
    [
      "finds the branch by an alias",
      [decimal("a.Price"), decimal("a.Tax")],
      ["null", decimal("a.Cost", { aliases: ["a.Price"] })],
      { "a.Price": 5n },
      { "a.Cost": 5n },
    ],
    [
      "finds the branch for a writer that is not a union",
      decimal("Tax"),
      [decimal("Price"), decimal("Tax")],
      5n,
      { Tax: 5n },
    ],
    [
      "finds the branch for a UUID",
      [uuid("Id"), decimal("Price")],
      [uuid("Other"), uuid("Id")],
      { Id: ID },
      { Id: ID },
    ],
  ];
  for (const [name, writerSchema, readerSchema, value, expected] of cases) {
    it(name, async () => {
      const writer = createType(writerSchema);
      const reader = createType(readerSchema);
      const tap = new ReadableTap(await writer.toBuffer(value));
      assertEquals(await reader.createResolver(writer).read(tap), expected);
    });

    it(`${name} synchronously`, () => {
      const writer = createType(writerSchema);
      const reader = createType(readerSchema);
      const tap = new SyncReadableTap(writer.toSyncBuffer(value));
      assertEquals(reader.createResolver(writer).readSync(tap), expected);
    });
  }
});

/*
 * The file was written with the official Java library, Avro 1.12.0, with
 * GenericDatumWriter and DataFileWriter. Its records have one field, a union of
 * null, a.b.Price and a.b.Tax, which are both decimals on a fixed.
 */
describe("a file from Java with two logical types on fixed in a union", () => {
  const bytes = Deno.readFileSync(
    new URL(
      "../../../test-data/java-logical-fixed-union.avro",
      import.meta.url,
    ),
  );
  const expected = [
    { u: { "a.b.Price": 5n } },
    { u: { "a.b.Tax": 7n } },
    { u: null },
  ];

  it("is read", async () => {
    const reader = AvroReader.fromBlob(new Blob([bytes]));
    assertEquals(await Array.fromAsync(reader.iterRecords()), expected);
  });

  it("is read synchronously", () => {
    const reader = SyncAvroReader.fromBuffer(bytes);
    assertEquals([...reader.iterRecords()], expected);
  });
});

/*
 * The specification, on names: "Complex types (record, enum, array, map, fixed)
 * have no namespace, but their names (as well as union) are permitted to be
 * reused as type names. This can be confusing to the human reader, but is always
 * unambiguous for binary serialization."
 *
 * Java and C++ refuse a union of a map and a fixed named "map". This library
 * always accepted it for a logical type on that fixed, and the specification
 * allows it, so it still does.
 */
describe("a logical type on a fixed that is named like another type", () => {
  const MAP: SchemaLike = { type: "map", values: "int" };
  const ARRAY: SchemaLike = { type: "array", items: "int" };
  const unions: [string, SchemaLike[], unknown, unknown][] = [
    ["map, after a map", [MAP, decimal("map")], { map: new Map([["a", 1]]) }, {
      fixed: 5n,
    }],
    ["map, before a map", [decimal("map"), MAP], { map: new Map([["a", 1]]) }, {
      fixed: 5n,
    }],
    ["array, after an array", [ARRAY, decimal("array")], { array: [1] }, {
      fixed: 5n,
    }],
    ["map, without a map", ["null", decimal("map")], null, { map: 5n }],
  ];
  for (const [name, schema, other, value] of unions) {
    it(`is written and read when it is ${name}`, () => {
      const type = createType(schema);
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    });

    it(`leaves the other branch as it is when it is ${name}`, () => {
      const type = createType(schema);
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(other)), other);
    });
  }

  it("can be next to another logical type on a fixed", () => {
    const type = createType([MAP, decimal("map"), decimal("Tax")]);
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer({ Tax: 7n })), {
      Tax: 7n,
    });
  });

  it("is resolved to the same branch of a reader's union", () => {
    const writer = createType([MAP, decimal("map")]);
    const reader = createType(["null", decimal("map"), MAP]);
    const tap = new SyncReadableTap(writer.toSyncBuffer({ fixed: 5n }));
    assertEquals(reader.createResolver(writer).readSync(tap), { fixed: 5n });
  });
});
