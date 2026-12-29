import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * The Avro specification: "Aliases function by re-writing the writer's schema
 * using aliases from the reader's schema." So the aliases in the writer's own
 * schema have no part in it.
 */
const fixed = (name: string, ...aliases: string[]): SchemaLike => ({
  type: "fixed",
  name,
  size: 2,
  aliases,
});
const bytes = new Uint8Array([1, 2]);

function read(writer: SchemaLike, reader: SchemaLike, value: unknown): unknown {
  const writerType = createType(writer);
  return createType(reader).createResolver(writerType).readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

describe("reading a renamed fixed type", () => {
  it("works with an alias in the reader's schema", () => {
    assertEquals(read(fixed("Old"), fixed("New", "Old"), bytes), bytes);
  });

  it("is refused with an alias in the writer's schema only", () => {
    assertThrows(
      () => read(fixed("New", "Old"), fixed("Old"), bytes),
      Error,
      "Schema evolution not supported from writer type: New to reader type: Old",
    );
  });

  it("is refused when both only share an alias", () => {
    assertThrows(
      () => read(fixed("A", "Old"), fixed("B", "Old"), bytes),
      Error,
      "Schema evolution not supported from writer type: A to reader type: B",
    );
  });
});

describe("reading a fixed type into a union", () => {
  const reader = [fixed("Old"), fixed("New")];

  it("ignores the writer's alias for an earlier type", () => {
    assertEquals(read(fixed("New", "Old"), reader, bytes), { New: bytes });
  });

  it("ignores the writer's alias asynchronously", async () => {
    const writer = createType(fixed("New", "Old"));
    const tap = new ReadableTap(await writer.toBuffer(bytes));
    assertEquals(
      await createType(reader).createResolver(writer).read(tap),
      { New: bytes },
    );
  });
});
