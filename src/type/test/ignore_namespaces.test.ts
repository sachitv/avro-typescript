import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import { RecordResolverCache } from "../../schemas/complex/record_resolver_cache.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";
import { AvroReader } from "../../avro_reader.ts";
import { SyncAvroReader } from "../../avro_reader_sync.ts";

/** Writes the value with one schema and reads it with the other. */
function resolveSync(
  writer: SchemaLike,
  reader: SchemaLike,
  value: unknown,
  ignoreNamespaces?: boolean,
) {
  const writerType = createType(writer);
  const resolver = createType(reader).createResolver(
    writerType,
    ignoreNamespaces === undefined
      ? undefined
      : new RecordResolverCache({ ignoreNamespaces }),
  );
  return resolver.readSync(new SyncReadableTap(writerType.toSyncBuffer(value)));
}

const writerRecord: SchemaLike = {
  type: "record",
  name: "a.User",
  fields: [
    { name: "id", type: "int" },
    { name: "kind", type: { type: "enum", name: "Kind", symbols: ["X"] } },
    { name: "hash", type: { type: "fixed", name: "Hash", size: 2 } },
    {
      name: "tags",
      type: { type: "array", items: ["null", "Kind"] },
    },
  ],
};

const readerRecord: SchemaLike = {
  type: "record",
  name: "b.User",
  fields: [
    { name: "id", type: "long" },
    { name: "kind", type: { type: "enum", name: "Kind", symbols: ["X"] } },
    { name: "hash", type: { type: "fixed", name: "Hash", size: 2 } },
    {
      name: "tags",
      type: { type: "array", items: ["null", "Kind"] },
    },
  ],
};

const value = {
  id: 1,
  kind: "X",
  hash: new Uint8Array([1, 2]),
  tags: [null, { "a.Kind": "X" }],
};

describe("ignoreNamespaces", () => {
  it("is off by default, so full names must match", () => {
    assertThrows(() => resolveSync(writerRecord, readerRecord, value));
    assertThrows(() => resolveSync(writerRecord, readerRecord, value, false));
  });

  it("matches records, enums, fixed types and union branches by their last name", () => {
    assertEquals(resolveSync(writerRecord, readerRecord, value, true), {
      id: 1n,
      kind: "X",
      hash: new Uint8Array([1, 2]),
      tags: [null, { "b.Kind": "X" }],
    });
  });

  it("does the same in an async read", async () => {
    const writerType = createType(writerRecord);
    const resolver = createType(readerRecord).createResolver(
      writerType,
      new RecordResolverCache({ ignoreNamespaces: true }),
    );
    const tap = new ReadableTap(writerType.toSyncBuffer(value));
    assertEquals((await resolver.read(tap) as { id: bigint }).id, 1n);
  });

  it("matches aliases by their last name", () => {
    const reader = {
      type: "enum",
      name: "c.Other",
      aliases: ["d.Kind"],
      symbols: ["X"],
    };
    const writer = { type: "enum", name: "a.Kind", symbols: ["X"] };
    assertEquals(resolveSync(writer, reader, "X", true), "X");
    assertThrows(() => resolveSync(writer, reader, "X"));
  });

  it("still compares the last names", () => {
    const writer = { type: "fixed", name: "a.Hash", size: 2 };
    const reader = { type: "fixed", name: "a.Other", size: 2 };
    assertThrows(() =>
      resolveSync(writer, reader, new Uint8Array([1, 2]), true)
    );
  });

  it("refuses a reader union whose branches then share a name", () => {
    const writer = { type: "fixed", name: "a.Hash", size: 2 };
    const reader = [
      { type: "fixed", name: "b.Hash", size: 2 },
      { type: "fixed", name: "c.Hash", size: 2 },
    ];
    assertThrows(
      () => resolveSync(writer, reader, new Uint8Array([1, 2]), true),
      Error,
      "Cannot tell which type of the union",
    );
    // Without the option, no branch has the writer's name.
    assertThrows(() => resolveSync(writer, reader, new Uint8Array([1, 2])));
  });
});

const weatherReader = {
  type: "record",
  name: "elsewhere.Weather",
  fields: [{ name: "station", type: "string" }],
} as const;

describe("ignoreNamespaces when reading a file", () => {
  it("applies to AvroReader", async () => {
    const bytes = await Deno.readFile("test-data/weather.avro");
    const strict = AvroReader.fromBuffer(bytes, {
      readerSchema: weatherReader,
    });
    let failed = false;
    try {
      for await (const _ of strict.iterRecords()) { /* reads nothing */ }
    } catch {
      failed = true;
    }
    assertEquals(failed, true);

    const reader = AvroReader.fromBuffer(bytes, {
      readerSchema: weatherReader,
      ignoreNamespaces: true,
    });
    const records = [];
    for await (const record of reader.iterRecords()) records.push(record);
    assertEquals(records[0], { station: "011990-99999" });
  });

  it("applies to SyncAvroReader", async () => {
    const bytes = await Deno.readFile("test-data/weather.avro");
    assertThrows(() =>
      Array.from(
        SyncAvroReader.fromBuffer(bytes, { readerSchema: weatherReader })
          .iterRecords(),
      )
    );
    const records = Array.from(
      SyncAvroReader.fromBuffer(bytes, {
        readerSchema: weatherReader,
        ignoreNamespaces: true,
      }).iterRecords(),
    );
    assertEquals(records[0], { station: "011990-99999" });
  });
});
