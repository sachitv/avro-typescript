// assertStrictEquals, as assertEquals takes -0 and 0 to be equal.
import { assertMatch, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncAvroFileParser } from "../../serialization/avro_file_parser_sync.ts";
import { SyncAvroFileWriter } from "../../serialization/avro_file_writer_sync.ts";
import { SyncInMemoryWritableBuffer } from "../../serialization/buffers/in_memory_buffer_sync.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { decode } from "../../serialization/text_encoding.ts";
import { createType, type SchemaLike } from "../create_type.ts";

/*
 * The Avro specification: "float: single precision (32-bit) IEEE 754
 * floating-point number" and "double: double precision (64-bit) IEEE 754
 * floating-point number". In IEEE 754, -0 and 0 are different values, so a
 * default of -0 must still be -0 for whoever reads the schema of a file.
 */

/** The `avro.schema` text of a file written with a field of this default. */
function headerText(type: SchemaLike, value: unknown): string {
  const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1024));
  new SyncAvroFileWriter(buffer, {
    schema: {
      type: "record",
      name: "R",
      fields: [{ name: "f", type, default: value }],
    } as SchemaLike,
  }).close();
  const header = new SyncAvroFileParser(buffer.getBufferCopy()).getHeader();
  return decode(header.meta.get("avro.schema")!);
}

/** The value that a reader with this schema fills in for data without `f`. */
function filledIn(text: string): unknown {
  const reader = createType(JSON.parse(text));
  const writer = createType({ type: "record", name: "R", fields: [] });
  const data = new SyncReadableTap(writer.toSyncBuffer({}));
  const { f } = reader.createResolver(writer).readSync(data) as { f: unknown };
  return f;
}

describe("a default of -0 in a file header", () => {
  for (const type of ["float", "double"] as const) {
    it(`is written as -0.0 for a ${type}`, () => {
      assertMatch(headerText(type, -0), /"default":-0\.0\}/);
    });

    it(`is read back as -0 for a ${type}`, () => {
      assertStrictEquals(filledIn(headerText(type, -0)), -0);
    });
  }

  it("is kept for a float default that rounds to -0", () => {
    assertMatch(headerText("float", -1e-50), /"default":-0\.0\}/);
  });

  it("is kept in an array", () => {
    const text = headerText({ type: "array", items: "double" }, [-0]);
    assertStrictEquals((filledIn(text) as number[])[0], -0);
  });

  it("is kept in a map", () => {
    const text = headerText({ type: "map", values: "float" }, { k: -0 });
    assertStrictEquals((filledIn(text) as Map<string, number>).get("k"), -0);
  });

  it("is kept in a record", () => {
    const text = headerText(
      { type: "record", name: "I", fields: [{ name: "x", type: "double" }] },
      { x: -0 },
    );
    assertStrictEquals((filledIn(text) as { x: number }).x, -0);
  });

  it("is kept in a union", () => {
    // The default names its branch, which is also read where a union default
    // is given plain.
    const text = headerText(["double", "null"], { double: -0 });
    assertStrictEquals((filledIn(text) as { double: number }).double, -0);
  });

  for (
    const type of [
      "int",
      "long",
      { type: "int", logicalType: "date" },
      { type: "int", logicalType: "time-millis" },
      { type: "long", logicalType: "timestamp-millis" },
    ] as const
  ) {
    it(`is written as 0 for ${JSON.stringify(type)}`, () => {
      assertMatch(headerText(type, -0), /"default":0\}/);
    });
  }
});
