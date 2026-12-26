import { assertInstanceOf, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { EnumType } from "../../schemas/complex/enum_type.ts";
import type { Type } from "../../schemas/type.ts";
import { createType } from "../create_type.ts";

describe("a registry that holds an invalid record", () => {
  function createRegistry() {
    const registry = new Map<string, Type>();
    createType({
      type: "record",
      name: "Invalid",
      fields: [{ name: "value", type: "Unknown" }],
    }, { registry });
    createType({
      type: "record",
      name: "Valid",
      fields: [{
        name: "color",
        type: { type: "enum", name: "Color", symbols: ["RED"] },
      }],
    }, { registry });
    return registry;
  }

  it("still finds types inside its other records", () => {
    const color = createType("Color", { registry: createRegistry() });
    assertInstanceOf(color, EnumType);
  });

  it("names both the missing type and the invalid record's error", () => {
    const error = assertThrows(
      () => createType("Missing", { registry: createRegistry() }),
      Error,
      "Undefined Avro type reference: Missing. " +
        "Another record has an error: Undefined Avro type reference: Unknown",
    );
    assertInstanceOf(error.cause, Error);
  });
});

it("a type defined after the invalid field is not the only one blamed", () => {
  // Color is defined, but building Inner stops at Unknown, just before it.
  const type = createType({
    type: "record",
    name: "Outer",
    fields: [
      {
        name: "inner",
        type: {
          type: "record",
          name: "Inner",
          fields: [
            { name: "invalid", type: "Unknown" },
            {
              name: "color",
              type: { type: "enum", name: "Color", symbols: ["RED"] },
            },
          ],
        },
      },
      { name: "color", type: "Color" },
    ],
  });
  assertThrows(
    () => type.toSyncBuffer({}),
    Error,
    "Undefined Avro type reference: Unknown",
  );
});
