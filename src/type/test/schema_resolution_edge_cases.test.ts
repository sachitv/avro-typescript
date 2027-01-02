import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import * as lib from "../../mod_no_codegen.ts";
import type { SchemaLike } from "../create_type.ts";

const { createType, ReadableTap, SyncReadableTap } = lib;
type Readable = lib.Type;
type Cache = InstanceType<typeof lib.RecordResolverCache>;
type Field = {
  name: string;
  type: unknown;
  default?: unknown;
  aliases?: string[];
};
const field = (name: string, type: unknown, extra: Partial<Field> = {}) => ({
  name,
  type,
  ...extra,
});
const record = (name: string, fields: Field[] = [], extra: object = {}) => ({
  type: "record",
  name,
  fields,
  ...extra,
});
const fixed = (name: string, size: number, extra: object = {}) => ({
  type: "fixed",
  name,
  size,
  ...extra,
});
const enumType = (name: string, symbols: string[], extra: object = {}) => ({
  type: "enum",
  name,
  symbols,
  ...extra,
});
const array = (items: unknown) => ({ type: "array", items });
const map = (values: unknown) => ({ type: "map", values });
const decimal = (
  precision: number,
  scale: number,
  underlying: object = { type: "bytes" },
) => ({ ...underlying, logicalType: "decimal", precision, scale });
const relaxed = () => new lib.RecordResolverCache({ ignoreNamespaces: true });
const type = (schema: unknown, options?: lib.ValueOptions) =>
  createType(schema as SchemaLike, options);
const pair = (
  writer: unknown,
  reader: unknown,
  cache?: Cache,
  options?: lib.ValueOptions,
) => {
  const writerType = type(writer, options);
  const readerType = type(reader, options);
  return {
    writer: writerType,
    resolver: readerType.createResolver(writerType, cache),
  };
};
const b = (...values: number[]) => Uint8Array.from(values);

async function checkData(
  writer: Readable,
  resolver: InstanceType<typeof lib.Resolver>,
  value: unknown,
  expected: unknown,
) {
  const syncData = writer.toSyncBuffer(value);
  const asyncData = await writer.toBuffer(value);
  assertEquals(new Uint8Array(syncData), new Uint8Array(asyncData));
  await checkWire(resolver, new Uint8Array(syncData), expected);
}

async function checkWire(
  resolver: InstanceType<typeof lib.Resolver>,
  data: Uint8Array<ArrayBuffer>,
  expected: unknown,
) {
  const sync = new SyncReadableTap(data.buffer);
  const async = new ReadableTap(data.buffer);
  for (
    const result of [
      resolver.readSync(sync),
      await resolver.read(async),
      resolver.fromBytes(data),
    ]
  ) {
    if (typeof expected === "number") {
      assert(Object.is(result, expected), Deno.inspect({ result, expected }));
    } else assertEquals(result, expected);
  }
}

async function check(
  writer: unknown,
  reader: unknown,
  value: unknown,
  expected: unknown,
  cache?: Cache,
  options?: lib.ValueOptions,
) {
  const resolution = pair(writer, reader, cache, options);
  await checkData(resolution.writer, resolution.resolver, value, expected);
}

async function checkReadFailure(
  resolver: InstanceType<typeof lib.Resolver>,
  data: Uint8Array<ArrayBuffer>,
  message: string,
) {
  assertThrows(
    () => resolver.readSync(new SyncReadableTap(data.buffer)),
    Error,
    message,
  );
  await assertRejects(
    () => resolver.read(new ReadableTap(data.buffer)),
    Error,
    message,
  );
  assertThrows(() => resolver.fromBytes(data), Error, message);
}

describe(
  "edge cases of names in schema resolution",
  () => {
    it("only relaxes matching, in both directions between null and inherited namespaces", async () => {
      const schema = (ns: string, kind: string) =>
        record("Outer", [
          field("local", record("Item", [field("n", kind)])),
          field("again", "Item"),
          field("empty", record("Empty", [], { namespace: "" })),
        ], { namespace: ns });
      const plain = schema("", "int");
      const dotted = schema("a.b", "int");
      const v = { local: { n: 1 }, again: { n: 2 }, empty: {} };
      for (const [w, r] of [[plain, dotted], [dotted, plain]]) {
        assertThrows(() => pair(w, r), Error, "Schema evolution not supported");
        await check(w, r, v, v, relaxed());
      }
      // Definitions and references still obey the fully qualified namespace.
      assertThrows(
        () =>
          (type(record("a.Outer", [
            field("definition", record("b.Item")),
            field("badRef", "Item"),
          ])) as lib.RecordType).getFields(),
        Error,
        "Undefined Avro type reference",
      );
    });

    it("qualifies a reader's relative alias using its actual dotted name, ignoring namespace attr", async () => {
      const reader = record("new.v2.Child", [field("n", "long")], {
        aliases: ["Old", "else.where.Renamed"],
        namespace: "ignored",
      });
      assertEquals((type(reader) as lib.RecordType).getAliases(), [
        "new.v2.Old",
        "else.where.Renamed",
      ]);
      for (const name of ["new.v2.Old", "else.where.Renamed"]) {
        await check(record(name, [field("n", "int")]), reader, { n: 1 }, {
          n: 1n,
        });
      }
      for (const name of ["Old", "different.Old", "Renamed"]) {
        const writer = record(name, [field("n", "int")]);
        assertThrows(
          () => pair(writer, reader),
          Error,
          "Schema evolution not supported",
        );
        await check(writer, reader, { n: 1 }, { n: 1n }, relaxed());
      }
      await check(
        record("old.All", [field("child", record("Child"))]),
        record("new.All", [
          field("child", record("NewChild", [], { aliases: ["Child"] })),
        ]),
        { child: {} },
        { child: {} },
        relaxed(),
      );
    });

    it("keeps a leading-dot alias literal in strict mode but shortens it when relaxed", async () => {
      // Java uses .Old as an explicit null-namespace alias. Avro permits
      // arbitrary alias strings but doesn't specify that escape syntax.
      const reader = record("new.Current", [], { aliases: [".Old"] });
      assertEquals((type(reader) as lib.RecordType).getAliases(), [".Old"]);
      assertThrows(
        () => pair(record("Old"), reader),
        Error,
        "Schema evolution not supported",
      );
      await check(record("Old"), reader, {}, {}, relaxed());
    });

    it("deduplicates multiple short aliases on one branch but rejects collisions across branches", async () => {
      const writer = record("old.Customer");
      const left = record("new.Client", [], {
        aliases: ["one.Customer", "two.Customer"],
      });
      const right = record("third.Customer");
      await check(writer, ["null", left], {}, { "new.Client": {} }, relaxed());
      assertThrows(
        () => pair(writer, [left, right], relaxed()),
        Error,
        "Cannot tell which type of the union",
      );
      assertThrows(
        () =>
          pair(writer, [
            left,
            record("third.Person", [], { aliases: ["three.Customer"] }),
          ], relaxed()),
        Error,
        "Cannot tell which type of the union",
      );
      // Here only one branch shares the full reader alias, so it wins.
      const exact = record("new.Buyer", [], { aliases: ["old.Customer"] });
      await check(
        writer,
        [left, exact, right],
        {},
        { "new.Buyer": {} },
        relaxed(),
      );
    });

    it("does not bypass an incompatible full name in favor of a viable short name", () => {
      const writer = record("a.Customer", [field("n", "int")]);
      const short = record("b.Customer", [field("n", "long")]);
      const exact = record("a.Customer", [field("required", "boolean")]);
      assertThrows(
        () => pair(writer, [short, exact], relaxed()),
        Error,
        "Schema evolution not supported",
      );
    });

    it("keeps a complex type keyword distinct from a qualified name", async () => {
      const writer = record("shop.map");
      const reader = [map("int"), record("new.map")];
      await check(writer, reader, {}, { "new.map": {} }, relaxed());
      await check(map("int"), reader, new Map([["x", 1]]), {
        map: new Map([["x", 1]]),
      }, relaxed());
      await check(
        record("shop.Outer", [field("a", writer), field("b", "map")]),
        record("new.Outer", [
          field("a", record("new.map", [field("n", "int", { default: 42 })])),
          field("b", "map"),
        ]),
        { a: {}, b: {} },
        { a: { n: 42 }, b: { n: 42 } },
        relaxed(),
      );
    });

    it("does not apply namespace relaxation to field aliases", async () => {
      const w = record("old.R", [field("id", "long")]);
      const r = record("new.R", [
        field("left", "long", { aliases: ["some.id"], default: 0n }),
        field("right", "long", { aliases: ["id"] }),
      ]);
      await check(w, r, { id: 8n }, { left: 0n, right: 8n }, relaxed());
    });

    it("keeps enum and error/record branches with an identical short name distinct", async () => {
      const e = enumType("old.Kind", ["A", "B"]);
      const r = record("before.Kind", [field("n", "int")], { type: "error" });
      const reader = [
        enumType("new.Kind", ["B", "A"]),
        record("after.Kind", [field("n", "long")]),
      ];
      await check(
        [e, r],
        reader,
        { "old.Kind": "A" },
        { "new.Kind": "A" },
        relaxed(),
      );
      await check([e, r], reader, { "before.Kind": { n: 3 } }, {
        "after.Kind": { n: 3n },
      }, relaxed());
      await check(r, reader[1], { n: 3 }, { n: 3n }, relaxed());
      assertThrows(
        () => pair(reader[1], r, relaxed()),
        Error,
        "Schema evolution not supported",
      );
    });

    it("resolves mutually recursive inherited names through a map of arrays of unions", async () => {
      const schema = (ns: string, n: string) =>
        record(ns + ".Node", [
          field("n", n),
          field(
            "edges",
            map(array([
              "null",
              record("Edge", [
                field("child", ["null", "Node"]),
              ]),
            ])),
          ),
        ]);
      const end = { n: 2, edges: new Map() };
      const v = {
        n: 1,
        edges: new Map([["x", [
          null,
          { "old.Edge": { child: { "old.Node": end } } },
        ]]]),
      };
      const expected = {
        n: 1n,
        edges: new Map([["x", [
          null,
          {
            "new.Edge": { child: { "new.Node": { n: 2n, edges: new Map() } } },
          },
        ]]]),
      };
      await check(
        schema("old", "int"),
        schema("new", "long"),
        v,
        expected,
        relaxed(),
      );
    });

    it("keeps separate resolver mappings for the same short name at different depths", async () => {
      const writer = record("old.Node", [
        field("a", "int"),
        field("child", record("inner.old.Node", [field("b", "long")])),
        field("again", "inner.old.Node"),
      ]);
      const reader = record("new.Node", [
        field("a", "long"),
        field(
          "child",
          record("inner.new.Node", [
            field("b", "double"),
            field("c", "boolean", { default: true }),
          ]),
        ),
        field("again", "inner.new.Node"),
      ]);
      await check(
        writer,
        reader,
        { a: 12, child: { b: 33n }, again: { b: 45n } },
        { a: 12n, child: { b: 33, c: true }, again: { b: 45, c: true } },
        relaxed(),
      );
    });

    it("keeps multiple writer records distinct on one reader and in writer-union alternatives", async () => {
      const left = record("a.User", [field("n", "int")]);
      const right = record("b.User", [
        field("extra", "string"),
        field("n", "float"),
      ]);
      const reader = type(record("out.User", [field("n", "double")]));
      const first = type(left);
      const second = type(right);
      const cache = relaxed();
      const firstResolver = reader.createResolver(first, cache);
      await checkData(first, firstResolver, { n: 3 }, { n: 3 });
      await checkData(second, reader.createResolver(second, cache), {
        extra: "skip",
        n: 1.5,
      }, { n: 1.5 });
      assertStrictEquals(reader.createResolver(first, cache), firstResolver);
      const both = type([left, right]);
      const merged = reader.createResolver(both, cache);
      await checkData(both, merged, { "a.User": { n: 3 } }, { n: 3 });
      await checkData(both, merged, { "b.User": { extra: "skip", n: 1.5 } }, {
        n: 1.5,
      });
    });

    it("reuses a cache after a mutually recursive failure without reusing a provisional resolver", async () => {
      const build = (ns: string, failing: boolean) =>
        type(record(ns + ".Node", [
          field("peer", record(ns + ".Peer", [field("up", ["null", "Node"])])),
          ...(failing ? [field("required", "long")] : []),
        ])) as lib.RecordType;
      const writer = build("old", false);
      const reader = build("new", true);
      const cache = relaxed();
      const bad = assertThrows(
        () => reader.createResolver(writer, cache),
        Error,
        "Field 'required'",
      );
      const wp = writer.getFields()[0].getType();
      const rp = reader.getFields()[0].getType();
      const peerResolver = rp.createResolver(wp, cache);
      await checkData(wp, peerResolver, { up: null }, { up: null });
      await checkReadFailure(
        peerResolver,
        new Uint8Array(wp.toSyncBuffer({
          up: { "old.Node": { peer: { up: null } } },
        })),
        "Cannot read a value of branch 1",
      );
      assertStrictEquals(
        assertThrows(() => reader.createResolver(writer, cache)),
        bad,
      );
      const good = build("new", false);
      await checkData(writer, good.createResolver(writer, cache), {
        peer: { up: null },
      }, { peer: { up: null } });
    });

    it("uses the reader's named defaults, producing an independently owned value on each read", async () => {
      const writer = type(record("old.Root"));
      const reader = type(record("new.Root", [
        field("node", record("Node", [field("n", "int")]), {
          default: { n: 7 },
        }),
        field("union", ["null", "Node"], { default: { n: 8 } }),
        field("fixed", fixed("F", 2), { default: "\x01\xff" }),
        field("enum", enumType("State", ["X", "Y"]), { default: "Y" }),
      ]));
      const resolver = reader.createResolver(writer, relaxed());
      const data = new Uint8Array(writer.toSyncBuffer({}));
      const v = resolver.fromBytes(data) as {
        node: { n: number };
        fixed: Uint8Array;
      };
      v.node.n = 99;
      v.fixed[0] = 99;
      await checkWire(resolver, data, {
        node: { n: 7 },
        union: { "new.Node": { n: 8 } },
        fixed: b(1, 255),
        enum: "Y",
      });
    });

    it("preserves logical fixed names and value shape in all reader/writer union wrapping combinations", async () => {
      const w = decimal(4, 1, fixed("old.Price", 2));
      const r = decimal(
        4,
        1,
        fixed("new.Value", 2, { aliases: ["other.Price"] }),
      );
      for (const writerWrap of ["always", "never"] as const) {
        const writer = type([w, "null"], { wrapUnions: writerWrap });
        const wv = writerWrap === "always" ? { "old.Price": -129n } : -129n;
        await checkData(
          writer,
          type(r).createResolver(writer, relaxed()),
          wv,
          -129n,
        );
        for (const readerWrap of ["always", "never"] as const) {
          const reader = type(["null", r], { wrapUnions: readerWrap });
          const rv = readerWrap === "always" ? { "new.Value": -129n } : -129n;
          await checkData(
            writer,
            reader.createResolver(writer, relaxed()),
            wv,
            rv,
          );
          const plainWriter = type(w);
          await checkData(
            plainWriter,
            reader.createResolver(plainWriter, relaxed()),
            -129n,
            rv,
          );
        }
      }
    });

    it("rejects short logical fixed collisions even when one precision differs", () => {
      const d = (ns: string, precision: number) =>
        decimal(precision, 1, fixed(ns + ".Amount", 2));
      assertThrows(
        () => pair(d("a", 3), [d("b", 4), d("c", 3)], relaxed()),
        Error,
        "it is a name or an alias of b.Amount and c.Amount",
      );
    });
  },
);

describe("edge cases of schema resolution by type", () => {
  it("rejects primitive names even under an explicit namespace", () => {
    // The specification reserves primitive names in any namespace, unlike the
    // names of complex types.
    for (const w of [record("a.int"), record("int", [], { namespace: "a" })]) {
      assertThrows(
        () => type(w),
        Error,
        "Cannot rename primitive Avro type: int",
      );
    }
  });

  it("refuses a union of a map and a record that is called map", () => {
    // The specification permits such names, and without wrappers the values can
    // be told apart. It is refused all the same, as Avro's library for Java does:
    // both have the same name in the JSON encoding. A namespace avoids it.
    const union = (name: string) => [map("int"), record(name)];
    for (const wrapUnions of ["always", "auto", "never"] as const) {
      assertThrows(
        () => type(union("map"), { wrapUnions }),
        Error,
        "Duplicate union branch of type name: map",
      );
      type(union("shop.map"), { wrapUnions });
    }
  });

  it("uses the first default branch that validates the whole named datum", async () => {
    const w = record("Root");
    const r = record("Root", [
      field("f", [fixed("OneByte", 1), fixed("TwoBytes", 2)], {
        default: "ab",
      }),
      field("r", [
        record("First", [field("flag", "boolean")]),
        record("Second", [field("n", "int")]),
      ], { default: { n: 7 } }),
    ]);
    await check(w, r, {}, {
      f: { TwoBytes: b(97, 98) },
      r: { Second: { n: 7 } },
    });
  });

  it("promotes numeric limits, signed zero, non-finites and long-to-float double-rounding ties", async () => {
    // Basic promotions and the first binary32 roundoffs are in promotion_to_float.test.ts.
    for (const i of [-2147483648, -16777217, 16777217, 2147483647]) {
      await check("int", "long", i, BigInt(i));
      await check("int", "float", i, Math.fround(i));
      await check("int", "double", i, i);
    }
    for (
      const n of [
        -(1n << 63n),
        -(2n ** 53n + 1n),
        2n ** 53n + 1n,
        (1n << 63n) - 1n,
      ]
    ) {
      await check("long", "double", n, Number(n));
      await check("long", "float", n, Math.fround(Number(n)));
    }
    // This integer is one above the binary32 midpoint but rounds to exactly
    // that midpoint if going through JS Number before rounding to binary32.
    const midpoint = (1n << 60n) + (1n << 36n);
    await check("long", "float", midpoint + 1n, 2 ** 60 + 2 ** 37);
    await check("long", "float", -midpoint - 1n, -(2 ** 60 + 2 ** 37));
    for (
      const n of [
        NaN,
        Infinity,
        -Infinity,
        -0,
        2 ** -149,
        3.4028234663852886e38,
      ]
    ) {
      await check("float", "double", n, Math.fround(n));
    }
  });

  it("uses first compatible reader union branch, including when a later match is exact", async () => {
    // Java prioritizes exact primitive matches; the Avro text says first match.
    await check("int", ["double", "int"], 7, { double: 7 });
    await check(["null", "int"], ["double", "int", "null"], { int: 7 }, {
      double: 7,
    });
    await check("bytes", ["string", "bytes"], b(0x61), { string: "a" });
    const p = pair("bytes", ["string", "bytes"]);
    await checkReadFailure(
      p.resolver,
      new Uint8Array(p.writer.toSyncBuffer(b(0xff))),
      "Cannot read bytes as a string",
    );
  });

  it("handles UTF-8 markers, Unicode strings and malformed bytes without divergent read paths", async () => {
    // Basic malformed bytes->string checks exist in bytes_read_as_string.test.ts.
    const utf8 = b(0xef, 0xbb, 0xbf, 0xf0, 0x9f, 0x98, 0x80);
    await check("bytes", "string", utf8, "\ufeff😀");
    await check("string", "bytes", "\ufeff😀", utf8);
    const p = pair(["null", "bytes"], "string");
    for (
      const invalid of [
        b(0xc0, 0x80),
        b(0xed, 0xa0, 0x80),
        b(0xe2, 0x82),
        b(0xf4, 0x90, 0x80, 0x80),
      ]
    ) {
      await checkReadFailure(
        p.resolver,
        new Uint8Array(p.writer.toSyncBuffer({ bytes: invalid })),
        "Cannot read bytes as a string",
      );
    }
    // Invalid wire strings are outside Avro's UTF-8 requirement. Current
    // native string decoding replaces and then string->bytes re-encodes.
    await checkWire(
      pair("string", "bytes").resolver,
      b(2, 0xff),
      b(0xef, 0xbf, 0xbd),
    );
  });

  it("reorders enum indices by symbols and applies only the reader default on the selected value", async () => {
    // Covered separately in enum_type.test.ts; combine reorder and fallback.
    const w = enumType("E", ["A", "B", "REMOVED"], { default: "A" });
    const r = enumType("E", ["B", "A"], { default: "B" });
    for (const [from, to] of [["A", "A"], ["B", "B"], ["REMOVED", "B"]]) {
      await check(w, r, from, to);
    }
    const p = pair(w, enumType("E", ["B", "A"]));
    await checkReadFailure(
      p.resolver,
      new Uint8Array(p.writer.toSyncBuffer("REMOVED")),
      "REMOVED",
    );
  });

  it("checks decimal precision and scale, and permits the plain underlying in either direction", async () => {
    for (const underlying of [{ type: "bytes" }, fixed("Amount", 2)]) {
      const d = decimal(4, 1, underlying);
      const representation = b(0xff, 0x7f);
      await check(d, d, -129n, -129n);
      await check(d, underlying, -129n, representation);
      await check(underlying, d, representation, -129n);
      assertThrows(
        () => pair(d, decimal(3, 1, underlying)),
        Error,
        "incompatible logical types",
      );
      assertThrows(
        () => pair(d, decimal(4, 2, underlying)),
        Error,
        "incompatible logical types",
      );
    }
    // Current policy also requires the underlying schemas to resolve.
    assertThrows(
      () => pair(decimal(4, 1), decimal(4, 1, fixed("Amount", 2))),
      Error,
      "Schema evolution not supported",
    );
    assertThrows(
      () => pair(decimal(4, 1, fixed("Amount", 2)), decimal(4, 1)),
      Error,
      "Schema evolution not supported",
    );
  });

  it("allows logical/plain primitive evolution but rejects different logical annotations", async () => {
    const date = { type: "int", logicalType: "date" };
    const time = { type: "int", logicalType: "time-millis" };
    await check(date, "int", 1, 1);
    await check("int", date, 1, 1);
    await check(date, "long", 1, 1n);
    await check(date, ["long", date], 1, { int: 1 });
    assertThrows(() => pair(date, time), Error, "incompatible logical types");
  });

  it("projects away each binary type without reading fields or losing alignment", async () => {
    const w = record("Outer", [
      field("null", "null"),
      field("boolean", "boolean"),
      field("int", "int"),
      field("long", "long"),
      field("float", "float"),
      field("double", "double"),
      field("bytes", "bytes"),
      field("string", "string"),
      field("fixed", fixed("Fixed", 2)),
      field("enum", enumType("Enum", ["ONE", "TWO"])),
      field("record", record("Inner", [field("n", "long")])),
      field("error", record("Issue", [field("x", "int")], { type: "error" })),
      field("array", array(["null", "long"])),
      field("map", map(["null", "int"])),
      field("logical", decimal(4, 1, fixed("Amount", 2))),
      field("union", ["null", "Inner"]),
      field("tail", "int"),
    ]);
    const v = {
      null: null,
      boolean: true,
      int: -10000,
      long: 1n << 60n,
      float: NaN,
      double: -0,
      bytes: b(0xff, 0x21),
      string: "\u00e9😀",
      fixed: b(1, 2),
      enum: "TWO",
      record: { n: -1000n },
      error: { x: 1 },
      array: [null, { long: 42n }],
      map: new Map([["x", null], ["y", { int: 2 }]]),
      logical: -129n,
      union: { Inner: { n: 2n } },
      tail: 77,
    };
    await check(w, record("Outer", [field("tail", "long")]), v, { tail: 77n });
  });

  it("skips mixed negative and positive array/map blocks and still reads the tail", async () => {
    const w = record("Outer", [
      field("a", array("int")),
      field("m", map("int")),
      field("tail", "int"),
    ]);
    const r = record("Outer", [field("tail", "int")]);
    const data = b(
      1,
      2,
      4,
      2,
      6,
      0, // array: count -1, size 1, item 2, count 1, item 3, end
      1,
      6,
      2,
      0x61,
      8,
      2,
      2,
      0x62,
      10,
      0, // map: {-1,3,a:4}, {1,b:5}, terminator
      14, // tail 7
    );
    await checkWire(pair(w, r).resolver, data, { tail: 7 });
    await checkWire(pair(w, w).resolver, data, {
      a: [2, 3],
      m: new Map([["a", 4], ["b", 5]]),
      tail: 7,
    });
  });

  it("rejects a truncated sized block when the field is projected out", async () => {
    for (const dropped of [array("int"), map("int")]) {
      const w = record("R", [field("drop", dropped)]);
      const r = record("R");
      // -1 item, declared 100 bytes, then no payload at all.
      await checkReadFailure(pair(w, r).resolver, b(1, 0xc8, 1), "");
    }
  });
});
