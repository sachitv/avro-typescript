import { assertEquals, assertNotStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import { RecordResolverCache } from "../../schemas/complex/record_resolver_cache.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { resolveNames } from "../../schemas/complex/resolve_names.ts";
import { LogicalType } from "../../schemas/logical/logical_type.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";

/** Writes the value with one schema and reads it with the other. */
function resolveSync(writer: SchemaLike, reader: SchemaLike, value: unknown) {
  const writerType = createType(writer);
  const resolver = createType(reader).createResolver(writerType);
  return resolver.readSync(
    new SyncReadableTap(writerType.toSyncBuffer(value)),
  );
}

const LIST: SchemaLike = {
  type: "record",
  name: "Node",
  fields: [
    { name: "value", type: "int" },
    { name: "next", type: ["null", "Node"] },
  ],
};

/** LIST with a wider value and a new field, at every level. */
const NEW_LIST: SchemaLike = {
  type: "record",
  name: "Node",
  fields: [
    { name: "value", type: "long" },
    { name: "next", type: ["null", "Node"] },
    { name: "note", type: "string", default: "" },
  ],
};

const LIST_VALUE = { value: 1, next: { Node: { value: 2, next: null } } };
const NEW_LIST_VALUE = {
  value: 1n,
  next: { Node: { value: 2n, next: null, note: "" } },
  note: "",
};

describe("schema evolution of a record that contains itself", () => {
  it("reads it with an equal schema", () => {
    assertEquals(resolveSync(LIST, LIST, LIST_VALUE), LIST_VALUE);
  });

  it("applies the changes at every level", () => {
    assertEquals(resolveSync(LIST, NEW_LIST, LIST_VALUE), NEW_LIST_VALUE);
  });

  it("applies the changes at every level of an async read", async () => {
    const writerType = createType(LIST);
    const resolver = createType(NEW_LIST).createResolver(writerType);
    const tap = new ReadableTap(writerType.toSyncBuffer(LIST_VALUE));
    assertEquals(await resolver.read(tap), NEW_LIST_VALUE);
  });

  it("works through an array", () => {
    const tree: SchemaLike = {
      type: "record",
      name: "Tree",
      fields: [{ name: "children", type: { type: "array", items: "Tree" } }],
    };
    const value = { children: [{ children: [] }, { children: [] }] };
    assertEquals(resolveSync(tree, tree, value), value);
  });

  it("works through a map", () => {
    const tree: SchemaLike = {
      type: "record",
      name: "Tree",
      fields: [{ name: "children", type: { type: "map", values: "Tree" } }],
    };
    const value = { children: new Map([["a", { children: new Map() }]]) };
    assertEquals(resolveSync(tree, tree, value), value);
  });

  it("works through a union on both sides", () => {
    const value = { Node: LIST_VALUE };
    assertEquals(
      resolveSync(["null", LIST], ["null", NEW_LIST], value),
      { Node: NEW_LIST_VALUE },
    );
  });

  it("works for two records that contain each other", () => {
    const schema: SchemaLike = {
      type: "record",
      name: "A",
      fields: [{
        name: "b",
        type: {
          type: "record",
          name: "B",
          fields: [{ name: "a", type: ["null", "A"] }],
        },
      }],
    };
    const value = { b: { a: { A: { b: { a: null } } } } };
    assertEquals(resolveSync(schema, schema, value), value);
  });

  it("still refuses a change that does not fit", () => {
    const reader: SchemaLike = {
      type: "record",
      name: "Node",
      fields: [
        { name: "next", type: ["null", "Node"] },
        { name: "added", type: "int" },
      ],
    };
    assertThrows(
      () => createType(reader).createResolver(createType(LIST)),
      Error,
      "Field 'added' missing from writer schema and has no default.",
    );
  });
});

describe("schema evolution after a union branch that does not fit", () => {
  it("does not reuse a record that was made for the failed branch", () => {
    // Bad is tried first and fails, after Shared was made to refer to it.
    const shared = {
      type: "record",
      name: "Shared",
      fields: [{ name: "up", type: ["null", "Bad", "Good"] }],
    };
    const registry = new Map();
    const reader = createType({
      type: "record",
      name: "Root",
      fields: [{
        name: "top",
        type: [
          {
            type: "record",
            name: "Bad",
            aliases: ["Up"],
            fields: [
              { name: "shared", type: shared },
              { name: "missing", type: "int" },
            ],
          },
          {
            type: "record",
            name: "Good",
            aliases: ["Up"],
            fields: [{ name: "shared", type: "Shared" }],
          },
        ],
      }],
    } as SchemaLike, { registry });
    const writer = createType({
      type: "record",
      name: "Root",
      fields: [{
        name: "top",
        type: {
          type: "record",
          name: "Up",
          fields: [{
            name: "shared",
            type: {
              type: "record",
              name: "Shared",
              fields: [{ name: "up", type: ["null", "Up"] }],
            },
          }],
        },
      }],
    });
    const value = { top: { shared: { up: { Up: { shared: { up: null } } } } } };
    const resolver = reader.createResolver(writer);
    assertEquals(
      resolver.readSync(new SyncReadableTap(writer.toSyncBuffer(value))),
      { top: { Good: { shared: { up: { Good: { shared: { up: null } } } } } } },
    );
  });
});

describe("schema evolution of records that are used many times", () => {
  it("keeps apart two writer records that are read into the same one", () => {
    const point = (name: string, type: string): SchemaLike => ({
      type: "record",
      name,
      fields: [{ name: "x", type }],
    } as SchemaLike);
    const line = (a: SchemaLike, b: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Line",
      fields: [{ name: "a", type: a }, { name: "b", type: b }],
    });
    const reader = {
      ...point("Point", "double") as object,
      aliases: ["IntPoint", "FloatPoint"],
    } as SchemaLike;
    assertEquals(
      resolveSync(
        line(point("IntPoint", "int"), point("FloatPoint", "float")),
        line(reader, "Point"),
        { a: { x: 1 }, b: { x: 0.5 } },
      ),
      { a: { x: 1 }, b: { x: 0.5 } },
    );
  });

  it("makes new resolvers for each call", () => {
    const reader = createType(LIST);
    const writer = createType(LIST);
    assertNotStrictEquals(
      reader.createResolver(writer),
      reader.createResolver(writer),
    );
  });

  it("uses a record's own fields when getFields is overridden", () => {
    class Reversed extends RecordType {
      override getFields() {
        return super.getFields().slice().reverse();
      }
    }
    const fields = [
      { name: "a", type: new IntType() },
      { name: "b", type: new IntType() },
    ];
    const names = resolveNames({ name: "Pair" });
    const writer = new RecordType({ ...names, fields });
    const value = { a: 1, b: 2 };
    const tap = new SyncReadableTap(writer.toSyncBuffer(value));
    const reader = new Reversed({ ...names, fields });
    assertEquals(reader.createResolver(writer).readSync(tap), value);
  });

  it("makes one resolver for each record", () => {
    // Two fields per level: resolving each on its own takes 2 ** 40 steps.
    const nested = (level: number): SchemaLike =>
      ({
        type: "record",
        name: `Level${level}`,
        fields: level === 0 ? [] : [
          { name: "a", type: nested(level - 1) },
          { name: "b", type: `Level${level - 1}` },
        ],
      }) as SchemaLike;
    createType(nested(40)).createResolver(createType(nested(40)));
  });
});

describe("schema evolution of a logical type that is stored as a record", () => {
  type Value = Record<string, unknown>;

  class WrappedType extends LogicalType<Value, Value> {
    constructor(record: RecordType) {
      super(record);
    }
    protected override isInstance(value: unknown): value is Value {
      return typeof value === "object";
    }
    protected override toUnderlying(value: Value): Value {
      return value;
    }
    protected override fromUnderlying(value: Value): Value {
      return value;
    }
    public override toJSON() {
      return "wrapped";
    }
  }

  const names = resolveNames({ name: "Pair" });
  const reader = new RecordType({ ...names, fields: [] });
  const writer = new RecordType({ ...names, fields: [] });

  /** Fails when the cache has no resolver for the two records yet. */
  function assertShared(resolvers: RecordResolverCache) {
    resolvers.getOrCreate(reader, writer, [], () => {
      throw new Error("The record's resolver is not in the cache.");
    });
  }

  it("shares the record's resolver when both sides have it", () => {
    const resolvers = new RecordResolverCache();
    new WrappedType(reader).createResolver(new WrappedType(writer), resolvers);
    assertShared(resolvers);
  });

  it("shares the record's resolver when the writer has a plain record", () => {
    const resolvers = new RecordResolverCache();
    new WrappedType(reader).createResolver(writer, resolvers);
    assertShared(resolvers);
  });
});
