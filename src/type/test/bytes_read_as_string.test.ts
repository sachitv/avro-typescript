import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../create_type.ts";

// The specification says "bytes is promotable to string", but not what happens
// to bytes that are not UTF-8. Reading those is an error.

const NOT_UTF8 = new Uint8Array([0xff, 0xfe]);
const MESSAGE = "Cannot read bytes as a string: ";

/** Writes the value with one schema and reads it with the other. */
function resolveSync(writer: SchemaLike, reader: SchemaLike, value: unknown) {
  const writerType = createType(writer);
  const resolver = createType(reader).createResolver(writerType);
  return resolver.readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

describe("bytes read as a string", () => {
  it("become the text they hold", () => {
    const bytes = new TextEncoder().encode("h\u00e9 \u{1f600}");
    assertEquals(resolveSync("bytes", "string", bytes), "h\u00e9 \u{1f600}");
  });

  it("keep a leading U+FEFF", () => {
    const bytes = new Uint8Array([0xef, 0xbb, 0xbf, 0x61]);
    assertEquals(resolveSync("bytes", "string", bytes), "\ufeffa");
  });

  it("are an error when they are not UTF-8", () => {
    assertThrows(
      () => resolveSync("bytes", "string", NOT_UTF8),
      Error,
      MESSAGE,
    );
  });

  it("are an error in async reads too", async () => {
    const writer = createType("bytes");
    const resolver = createType("string").createResolver(writer);
    const tap = new ReadableTap(writer.toSyncBuffer(NOT_UTF8));
    await assertRejects(() => resolver.read(tap), Error, MESSAGE);
  });

  it("are an error in a union where string comes before bytes", () => {
    // string is the first branch that matches, so bytes is not used.
    const union: SchemaLike = ["string", "bytes"];
    assertThrows(
      () => resolveSync(union, union, { bytes: NOT_UTF8 }),
      Error,
      MESSAGE,
    );
  });

  it("stay bytes in a union where bytes comes first", () => {
    const union: SchemaLike = ["bytes", "string"];
    const value = { bytes: NOT_UTF8 };
    assertEquals(resolveSync(union, union, value), value);
  });
});
