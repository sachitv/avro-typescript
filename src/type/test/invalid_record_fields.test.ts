import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { SchemaLike } from "../create_type.ts";
import { createType } from "../create_type.ts";

/** Fields are only built when a record is first used, so this is accepted. */
const INVALID: SchemaLike = {
  type: "record",
  name: "Invalid",
  fields: [{ name: "value", type: "Unknown" }],
};

/** A valid record with the invalid one inside. */
const OUTER: SchemaLike = {
  type: "record",
  name: "Outer",
  fields: [{ name: "inner", type: INVALID }],
};

/** Tries more than once, as only the first attempt used to report the error. */
function assertAlwaysReportsUnknown(use: () => unknown): void {
  for (let attempt = 0; attempt < 3; attempt++) {
    assertThrows(use, Error, "Undefined Avro type reference: Unknown");
  }
}

describe("a record with an unknown field type", () => {
  it("fails in the same way on every read", () => {
    const type = createType(INVALID);
    assertAlwaysReportsUnknown(() => type.fromSyncBuffer(new ArrayBuffer(0)));
  });

  it("fails in the same way on every write", () => {
    const type = createType(INVALID);
    assertAlwaysReportsUnknown(() => type.toSyncBuffer({}));
  });

  it("fails in the same way on every write of a record around it", () => {
    const type = createType(OUTER);
    assertAlwaysReportsUnknown(() => type.toSyncBuffer({ inner: {} }));
  });

  it("fails in the same way on every read of a record around it", () => {
    const type = createType(OUTER);
    assertAlwaysReportsUnknown(() => type.fromSyncBuffer(new ArrayBuffer(0)));
  });

  it("fails in the same way on every unchecked write of a record around it", () => {
    const type = createType(OUTER, { validate: false });
    assertAlwaysReportsUnknown(() => type.toSyncBuffer({ inner: {} }));
  });
});

describe("a record with the same field name twice", () => {
  it("fails in the same way on every write", () => {
    const type = createType({
      type: "record",
      name: "Twice",
      fields: [{ name: "a", type: "int" }, { name: "a", type: "int" }],
    });
    for (let attempt = 0; attempt < 3; attempt++) {
      assertThrows(() => type.toSyncBuffer({ a: 1 }), Error, "Duplicate");
    }
  });
});
