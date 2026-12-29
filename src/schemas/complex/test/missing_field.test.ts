import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ValidationError } from "../../error.ts";
import { IntType } from "../../primitive/int_type.ts";
import {
  missingFieldReason,
  refuseInheritedField,
  throwMissingField,
} from "../missing_field.ts";

const INHERITED = "the field is inherited; set it on the value itself";

class Point {
  get x(): number {
    return 1;
  }
}

class Point3D extends Point {}

describe("missingFieldReason", () => {
  it("names cloneFromValue() for a field with a default", () => {
    assertEquals(
      missingFieldReason({}, "x", true),
      "the field is missing; cloneFromValue() fills in its default",
    );
  });

  it("only says that a field without a default is missing", () => {
    assertEquals(missingFieldReason({}, "x", false), "the field is missing");
  });

  it("recognizes a getter of the class", () => {
    assertEquals(missingFieldReason(new Point(), "x", true), INHERITED);
  });

  it("recognizes a getter of a parent class", () => {
    assertEquals(missingFieldReason(new Point3D(), "x", true), INHERITED);
  });

  it("recognizes a property of a prototype without a prototype", () => {
    const prototype = Object.assign(Object.create(null), { x: 1 });
    const value = Object.create(prototype);
    assertEquals(missingFieldReason(value, "x", false), INHERITED);
  });

  it("does not take a field called toString as inherited", () => {
    assertEquals(
      missingFieldReason({}, "toString", false),
      "the field is missing",
    );
  });

  it("accepts an object without a prototype", () => {
    assertEquals(
      missingFieldReason(Object.create(null), "x", false),
      "the field is missing",
    );
  });
});

describe("throwMissingField", () => {
  it("throws a ValidationError with the path to the field", () => {
    const error = assertThrows(
      () => throwMissingField({}, "x", false, new IntType()),
      ValidationError,
      "at path: x (the field is missing)",
    );
    assertEquals(error.path, ["x"]);
  });
});

describe("refuseInheritedField", () => {
  it("throws for an inherited field", () => {
    assertThrows(
      () => refuseInheritedField(new Point(), "x"),
      Error,
      "Record field x is inherited. Set it on the value itself.",
    );
  });

  it("accepts a missing field", () => {
    refuseInheritedField({}, "x");
  });
});
