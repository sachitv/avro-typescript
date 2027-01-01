import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { SchemaLike } from "../../../type/create_type.ts";
import { createType } from "../../../type/create_type.ts";
import { BooleanType } from "../../primitive/boolean_type.ts";
import { LogicalType } from "../../logical/logical_type.ts";
import { getFixedByteSize } from "../fixed_byte_size.ts";
import { FixedType } from "../fixed_type.ts";
import { RecordType } from "../record_type.ts";

const record = (...types: unknown[]) => ({
  type: "record",
  name: "R",
  fields: types.map((type, i) => ({ name: `f${i}`, type })),
});
const sizeOf = (schema: unknown) =>
  getFixedByteSize(createType(schema as SchemaLike));

/** A logical type that does not change the value. */
class Plain extends LogicalType<unknown, unknown> {
  constructor() {
    super(new BooleanType());
  }
  protected isInstance(_value: unknown): _value is unknown {
    return true;
  }
  public override toJSON() {
    return "boolean";
  }
  protected toUnderlying(value: unknown): unknown {
    return value;
  }
  protected fromUnderlying(value: unknown): unknown {
    return value;
  }
}

describe("getFixedByteSize", () => {
  it("returns the size of types that have one", () => {
    const fixed = { type: "fixed", name: "F", size: 12 };
    for (
      const [schema, size] of [
        ["null", 0],
        ["boolean", 1],
        ["float", 4],
        ["double", 8],
        [fixed, 12],
        [{ ...fixed, logicalType: "duration" }, 12],
        [record(), 0],
        [record("null", "double", { ...record("boolean"), name: "S" }), 9],
        // The same record twice, which is not one inside itself.
        [record({ ...record("float"), name: "S" }, "S"), 8],
      ]
    ) {
      assertEquals(sizeOf(schema), size, JSON.stringify(schema));
    }
  });

  it("looks at a record that is used many times only once", () => {
    // Each record has the one before it twice, so the last has 2^60 booleans.
    let schema: unknown = "boolean";
    for (let i = 0; i < 60; i++) {
      const name = `R${i}`;
      const second = i === 0 ? schema : `R${i - 1}`;
      schema = { ...record(schema, second), name };
    }
    assertEquals(sizeOf(schema), 2 ** 60);
  });

  it("returns undefined if it depends on the value", () => {
    for (
      const schema of [
        "int",
        "long",
        "string",
        "bytes",
        ["null"],
        { type: "enum", name: "E", symbols: ["A"] },
        { type: "array", items: "null" },
        { type: "map", values: "null" },
        { type: "long", logicalType: "timestamp-millis" },
        record("double", "int"),
        record("double", ["null", "R"]),
        // No data can have a value of it, as it does not end.
        record("double", "R"),
      ]
    ) {
      assertEquals(sizeOf(schema), undefined, JSON.stringify(schema));
    }
  });

  it("returns undefined for a subclass that skips in its own way", () => {
    class OwnBoolean extends BooleanType {
      public override async skip(): Promise<void> {}
      public override skipSync(): void {}
    }
    class OwnFixed extends FixedType {
      public override async skip(): Promise<void> {}
      public override skipSync(): void {}
    }
    class OwnRecord extends RecordType {
      public override async skip(): Promise<void> {}
      public override skipSync(): void {}
    }
    class OwnLogical extends Plain {
      public override async skip(): Promise<void> {}
      public override skipSync(): void {}
    }
    const own = new OwnRecord({
      fullName: "R",
      namespace: "",
      aliases: [],
      fields: [],
    });
    assertEquals(getFixedByteSize(new OwnBoolean()), undefined);
    assertEquals(
      getFixedByteSize(
        new OwnFixed({ fullName: "F", namespace: "", aliases: [], size: 3 }),
      ),
      undefined,
    );
    assertEquals(getFixedByteSize(own), undefined);
    assertEquals(
      getFixedByteSize(new OwnLogical()),
      undefined,
    );
    assertEquals(getFixedByteSize(new Plain()), 1);
    assertEquals(getFixedByteSize(new (class extends BooleanType {})()), 1);
  });
});
