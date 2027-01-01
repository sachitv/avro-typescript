import { assertEquals, assertStrictEquals } from "@std/assert";
import { afterEach, beforeEach, describe, it } from "@std/testing/bdd";
import { createType } from "../../../type/create_type.ts";
import { type Codegen, getCodegen, registerCodegen } from "../codegen.ts";
import { FunctionCodegen } from "../function_codegen.ts";

describe("registerCodegen", () => {
  let previous: Codegen | undefined;
  beforeEach(() => {
    previous = getCodegen();
  });
  afterEach(() => registerCodegen(previous));

  it("turns code generation on and off", () => {
    const codegen = new FunctionCodegen();
    registerCodegen(codegen);
    assertStrictEquals(getCodegen(), codegen);
    registerCodegen(undefined);
    assertEquals(getCodegen(), undefined);
  });

  it("replaces the one before", () => {
    registerCodegen(new FunctionCodegen());
    const codegen = new FunctionCodegen();
    registerCodegen(codegen);
    assertStrictEquals(getCodegen(), codegen);
  });

  it("decides what makes the code of types used from then on", () => {
    let made = 0;
    class Counting extends FunctionCodegen {
      override generate<T>(
        ...args: Parameters<FunctionCodegen["generate"]>
      ): T | undefined {
        made++;
        return super.generate<T>(...args);
      }
    }
    const roundTrip = () => {
      const type = createType({
        type: "record",
        name: "R",
        fields: [{ name: "a", type: ["null", "int"] }],
      });
      const value = { a: { int: 1 } };
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    };
    registerCodegen(new Counting());
    roundTrip();
    const before = made;
    assertEquals(before > 0, true);
    registerCodegen(undefined);
    roundTrip();
    assertEquals(made, before);
  });
});
