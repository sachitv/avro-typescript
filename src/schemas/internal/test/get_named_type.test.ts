import { assert, assertEquals, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { LogicalType } from "../../logical/logical_type.ts";
import { getNamedType } from "../get_named_type.ts";

describe("getNamedType", () => {
  it("returns a type that has a name itself", () => {
    const schemas: SchemaLike[] = [
      { type: "record", name: "org.example.A", fields: [] },
      { type: "error", name: "org.example.A", fields: [] },
      { type: "enum", name: "org.example.A", symbols: ["X"] },
      { type: "fixed", name: "org.example.A", size: 2 },
    ];
    for (const schema of schemas) {
      const type = createType(schema);
      assertStrictEquals(getNamedType(type), type);
    }
  });

  it("returns the named type inside a logical type", () => {
    const type = createType({
      type: "fixed",
      name: "org.example.Price",
      size: 8,
      logicalType: "decimal",
      precision: 10,
    });
    assert(type instanceof LogicalType);
    const named = getNamedType(type);
    assertStrictEquals(named, type.getUnderlyingType());
    assertEquals(named?.getFullName(), "org.example.Price");
  });

  it("returns undefined for a type without a name", () => {
    const named: SchemaLike = { type: "fixed", name: "A", size: 2 };
    const schemas: SchemaLike[] = [
      "string",
      // A logical type, of which the type inside has no name either.
      { type: "bytes", logicalType: "decimal", precision: 10 },
      // What these contain has a name, but they do not.
      { type: "array", items: named },
      { type: "map", values: named },
      ["null", named],
    ];
    for (const schema of schemas) {
      assertEquals(getNamedType(createType(schema)), undefined);
    }
  });
});
