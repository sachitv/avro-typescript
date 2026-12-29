import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

/*
 * The Avro specification: "Aliases function by re-writing the writer's schema
 * using aliases from the reader's schema." So the aliases in the writer's own
 * schema have no part in it.
 */
function record(field: object) {
  return createType({
    type: "record",
    name: "R",
    fields: [{ type: "int", ...field }],
  });
}

function read(writerField: object, readerField: object, value: unknown) {
  const writer = record(writerField);
  return record(readerField).createResolver(writer).readSync(
    new SyncReadableTap(writer.toSyncBuffer(value)),
  );
}

describe("reading a renamed field", () => {
  it("works with an alias in the reader's schema", () => {
    const reader = { name: "new", aliases: ["old"] };
    assertEquals(read({ name: "old" }, reader, { old: 7 }), { new: 7 });
  });

  it("is refused with an alias in the writer's schema only", () => {
    const writer = { name: "new", aliases: ["old"] };
    assertThrows(
      () => read(writer, { name: "old" }, { new: 7 }),
      Error,
      "Field 'old' missing from writer schema and has no default.",
    );
  });

  // "if the reader's record schema has a field that contains a default value,
  // and writer's schema does not have a field with the same name, then the
  // reader should use the default value from its field."
  it("gives the default with an alias in the writer's schema only", () => {
    const writer = { name: "new", aliases: ["old"] };
    const reader = { name: "old", default: 0 };
    assertEquals(read(writer, reader, { new: 7 }), { old: 0 });
  });
});
