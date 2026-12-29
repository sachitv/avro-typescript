import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../create_type.ts";
import type { NamedType } from "../../schemas/complex/named_type.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";

/*
 * The Avro specification, on the aliases of records, fields, enums and fixed
 * types: "aliases: a JSON array of strings, providing alternate names".
 */
const NAMED_TYPES = [
  { type: "record", name: "New", fields: [] },
  { type: "error", name: "New", fields: [] },
  { type: "enum", name: "New", symbols: ["A"] },
  { type: "fixed", name: "New", size: 1 },
];

const INVALID_ALIASES = [
  [1],
  ["Old", 1],
  [null],
  [["Old"]],
  "Old",
  5,
  null,
  {},
];

// A record reads its fields when they are first used.
function getFieldAliases(field: object): string[] {
  const type = createType({
    type: "record",
    name: "R",
    fields: [{ name: "new", type: "int", ...field }],
  }) as RecordType;
  return type.getField("new")!.getAliases();
}

for (const schema of NAMED_TYPES) {
  describe(`the aliases of a type: ${schema.type}`, () => {
    for (const aliases of INVALID_ALIASES) {
      it(`cannot be ${JSON.stringify(aliases)}`, () => {
        assertThrows(
          () => createType({ ...schema, aliases }),
          Error,
          "The aliases of New must be an array of strings: ",
        );
      });
    }

    it("can be strings", () => {
      const type = createType({ ...schema, aliases: ["Old"] }) as NamedType;
      assertEquals(type.getAliases(), ["Old"]);
    });

    it("can be an empty array", () => {
      const type = createType({ ...schema, aliases: [] }) as NamedType;
      assertEquals(type.getAliases(), []);
    });

    it("can be left out", () => {
      const type = createType(schema) as NamedType;
      assertEquals(type.getAliases(), []);
    });
  });
}

describe("the aliases of a field", () => {
  for (const aliases of INVALID_ALIASES) {
    it(`cannot be ${JSON.stringify(aliases)}`, () => {
      assertThrows(
        () => getFieldAliases({ aliases }),
        Error,
        "The aliases of new must be an array of strings: ",
      );
    });
  }

  it("can be strings", () => {
    assertEquals(getFieldAliases({ aliases: ["old"] }), ["old"]);
  });

  it("can be an empty array", () => {
    assertEquals(getFieldAliases({ aliases: [] }), []);
  });

  it("can be left out", () => {
    assertEquals(getFieldAliases({}), []);
  });
});
