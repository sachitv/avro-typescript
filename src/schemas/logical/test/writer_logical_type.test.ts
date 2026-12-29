import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../../type/create_type.ts";
import { isWriterLogicalType } from "../writer_logical_type.ts";

describe("isWriterLogicalType", () => {
  it("is true for a logical type", () => {
    const type = createType({ type: "int", logicalType: "date" });
    assertEquals(isWriterLogicalType(type), true);
  });

  it("is false for its underlying type", () => {
    assertEquals(isWriterLogicalType(createType("int")), false);
  });
});
