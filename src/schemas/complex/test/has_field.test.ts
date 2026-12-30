import { assert, assertFalse } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { hasField } from "../has_field.ts";

class Point {
  x = 1;
  get y(): number {
    return 2;
  }
}

describe("hasField", () => {
  it("finds an own property", () => {
    assert(hasField({ x: 1 }, "x"));
  });

  it("finds an own property that is undefined", () => {
    assert(hasField({ x: undefined }, "x"));
  });

  it("finds a getter of a class", () => {
    assert(hasField(new Point(), "y"));
  });

  it("finds a getter of a parent class", () => {
    class NamedPoint extends Point {}
    assert(hasField(new NamedPoint(), "y"));
  });

  it("does not call a getter", () => {
    const record = {
      get x() {
        throw new Error("The getter was called.");
      },
    };
    assert(hasField(Object.create(record), "x"));
  });

  it("does not find a missing field", () => {
    assertFalse(hasField({ x: 1 }, "y"));
  });

  for (const name of ["toString", "constructor", "__proto__"]) {
    it(`does not find ${name}, which every object inherits`, () => {
      assertFalse(hasField(new Point(), name));
    });
  }

  it("finds an own property called toString", () => {
    assert(hasField({ toString: "text" }, "toString"));
  });

  it("finds an own property of an object without a prototype", () => {
    const record = Object.assign(Object.create(null), { x: 1 });
    assert(hasField(record, "x"));
  });
});
