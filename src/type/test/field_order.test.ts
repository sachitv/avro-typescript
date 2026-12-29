import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../create_type.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";

/*
 * The Avro specification, on the order of a field: "Valid values are
 * "ascending" (the default), "descending", or "ignore"."
 */
function getOrder(field: object): string {
  const type = createType({
    type: "record",
    name: "R",
    fields: [{ name: "x", type: "int", ...field }],
  }) as RecordType;
  return type.getField("x")!.getOrder();
}

describe("the order of a field", () => {
  for (const order of ["ascending", "descending", "ignore"]) {
    it(`can be ${order}`, () => {
      assertEquals(getOrder({ order }), order);
    });
  }

  it("is ascending when it is not given", () => {
    assertEquals(getOrder({}), "ascending");
  });

  for (const order of ["sideways", "Descending", "", null, 1]) {
    it(`cannot be ${JSON.stringify(order)}`, () => {
      assertThrows(
        () => getOrder({ order }),
        Error,
        `Invalid record field order: ${order}`,
      );
    });
  }
});
