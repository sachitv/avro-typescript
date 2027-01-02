import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SchemaJSONScope } from "../../schema_json_scope.ts";

import { ReadableTap } from "../../../serialization/tap.ts";
import { TestTap as Tap } from "../../../serialization/test/test_tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../../serialization/tap_sync.ts";
import { EnumType } from "../enum_type.ts";
import { resolveNames } from "../resolve_names.ts";
import { IntType } from "../../primitive/int_type.ts";
import { createType } from "../../../type/create_type.ts";
import { RecordResolverCache } from "../record_resolver_cache.ts";

function createEnum(params: {
  name: string;
  namespace?: string;
  aliases?: string[];
  symbols: string[];
  default?: string;
}): EnumType {
  const { symbols, default: defaultValue, ...nameInfo } = params;
  const resolved = resolveNames(nameInfo);
  return new EnumType({ ...resolved, symbols, default: defaultValue });
}

describe("EnumType", () => {
  describe("constructor validation", () => {
    it("requires a non-empty symbols array", () => {
      assertThrows(
        () =>
          createEnum({
            name: "Empty",
            symbols: [],
          }),
        Error,
        "EnumType requires a non-empty symbols array.",
      );
    });

    it("rejects invalid symbol names", () => {
      assertThrows(
        () =>
          createEnum({
            name: "InvalidSymbol",
            symbols: ["0BAD"],
          }),
        Error,
        "Invalid enum symbol",
      );
    });

    it("rejects duplicate symbols", () => {
      assertThrows(
        () =>
          createEnum({
            name: "Dup",
            symbols: ["A", "B", "A"],
          }),
        Error,
        "Duplicate enum symbol: A",
      );
    });

    it("rejects default not in symbols", () => {
      assertThrows(
        () =>
          createEnum({
            name: "Test",
            symbols: ["A", "B"],
            default: "C",
          }),
        Error,
        "Default value must be a member of the symbols array.",
      );
    });
  });

  describe("default values", () => {
    it("returns default value when set", () => {
      const type = createEnum({
        name: "Test",
        symbols: ["A", "B"],
        default: "A",
      });
      assertEquals(type.getDefault(), "A");
    });

    it("returns undefined when no default", () => {
      const type = createEnum({
        name: "Test",
        symbols: ["A", "B"],
      });
      assertEquals(type.getDefault(), undefined);
    });
  });

  describe("toJSON", () => {
    it("returns the full definition", () => {
      const type = createEnum({ name: "Letter", symbols: ["A", "B"] });
      assertEquals(type.toJSON(), {
        name: "Letter",
        type: "enum",
        symbols: ["A", "B"],
      });
    });

    it("includes the default when set", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
        default: "B",
      });
      assertEquals(type.toJSON(), {
        name: "Letter",
        type: "enum",
        symbols: ["A", "B"],
        default: "B",
      });
    });

    it("uses the full name", () => {
      const type = createEnum({
        name: "Letter",
        namespace: "org.example",
        symbols: ["A"],
      });
      assertEquals(
        (type.toJSON() as { name: string }).name,
        "org.example.Letter",
      );
    });

    it("returns symbols that do not alias the type's own", () => {
      const type = createEnum({ name: "Letter", symbols: ["A", "B"] });
      (type.toJSON() as { symbols: string[] }).symbols.push("C");
      assertEquals(type.getSymbols(), ["A", "B"]);
    });

    it("parses back to an equivalent type", () => {
      const type = createType({
        type: "record",
        name: "org.example.Row",
        fields: [{
          name: "letter",
          type: {
            type: "enum",
            name: "Letter",
            symbols: ["A", "B"],
            default: "A",
          },
        }],
      });
      const reparsed = createType(JSON.parse(JSON.stringify(type)));
      assertEquals(reparsed.toJSON(), type.toJSON());
      const value = { letter: "B" };
      assertEquals(reparsed.fromSyncBuffer(type.toSyncBuffer(value)), value);
    });
  });

  describe("serialization", () => {
    it("serializes and deserializes values", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });

      const buffer = await type.toBuffer("B");
      const value = await type.fromBuffer(buffer);

      assertEquals(value, "B");
    });

    it("throws when writing an unknown value", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A"],
      });
      await assertRejects(async () => await type.toBuffer("B"));
    });

    it("throws when reading an out-of-range index", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A"],
      });
      const tap = new Tap(new ArrayBuffer(1));
      await tap.writeLong(2n);
      tap._testOnlyResetPos();
      await assertRejects(async () => await type.read(tap));
    });

    it("reads the index as an int, which takes at most 5 bytes", async () => {
      // 1 with extra zero bits, which no writer needs but a varint may have.
      const padded = (length: number) => {
        const bytes = new Uint8Array(length).fill(0x80);
        bytes[0] = 0x82;
        bytes[length - 1] = 0;
        return bytes.buffer;
      };
      for (
        const type of [
          createEnum({ name: "E", symbols: ["A", "B"] }),
          new IntType(),
        ]
      ) {
        const expected = type instanceof IntType ? 1 : "B";
        for (const length of [2, 5]) {
          const buffer = padded(length);
          assertEquals(await type.fromBuffer(buffer), expected);
          assertEquals(type.fromSyncBuffer(buffer), expected);
          assertEquals(type.readSync(new SyncReadableTap(buffer)), expected);
          assertEquals(await type.read(new ReadableTap(buffer)), expected);
        }
        const buffer = padded(6);
        await assertRejects(() => type.fromBuffer(buffer), RangeError);
        assertThrows(() => type.fromSyncBuffer(buffer), RangeError);
        assertThrows(
          () => type.readSync(new SyncReadableTap(buffer)),
          RangeError,
        );
        await assertRejects(
          () => type.read(new ReadableTap(buffer)),
          RangeError,
        );
      }
    });

    it("refuses an index below or above those of the symbols", async () => {
      const type = createEnum({ name: "Letter", symbols: ["A", "B"] });
      for (const index of [-1, 2, 5]) {
        const buffer = new IntType().toSyncBuffer(index);
        const message = `Invalid enum index ${index} for Letter`;
        for (
          const read of [
            () => type.fromSyncBuffer(buffer),
            () => type.readSync(new SyncReadableTap(buffer)),
          ]
        ) {
          assertThrows(read, Error, message);
        }
        for (
          const read of [
            () => type.fromBuffer(buffer),
            () => type.read(new ReadableTap(buffer)),
          ]
        ) {
          await assertRejects(read, Error, message);
        }
      }
    });
  });

  describe("validation", () => {
    it("validates values and triggers error hooks", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });

      let called = false;
      type.isValid("A");
      type.isValid("C", {
        errorHook: (path, value, schema) => {
          called = true;
          assertEquals(path, []);
          assertEquals(value, "C");
          assert(schema === type);
        },
      });
      assert(called);
    });

    it("returns defensive copies for symbols", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });

      const symbols = type.getSymbols();
      assertEquals(symbols, ["A", "B"]);
      symbols.push("C");
      assertEquals(type.getSymbols(), ["A", "B"]);
    });
  });

  describe("skip operations", () => {
    it("skips encoded values", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = await type.toBuffer("C");
      const tap = new Tap(buffer);
      await type.skip(tap);
      assertEquals(tap.getPos(), buffer.byteLength);
    });

    it("skips encoded values via sync taps", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = type.toSyncBuffer("C");
      const tap = new SyncReadableTap(buffer);
      type.skipSync(tap);
      assertEquals(tap.getPos(), buffer.byteLength);
    });
  });

  describe("sync operations", () => {
    it("round-trips via sync buffer", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = type.toSyncBuffer("B");
      assertEquals(type.fromSyncBuffer(buffer), "B");
    });

    it("reads and writes via sync taps", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = new ArrayBuffer(16);
      const writeTap = new SyncWritableTap(buffer);
      type.writeSync(writeTap, "A");
      const readTap = new SyncReadableTap(buffer);
      assertEquals(type.readSync(readTap), "A");
      assertEquals(readTap.getPos(), writeTap.getPos());
    });

    it("throws when writeSync receives an unknown symbol", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = new ArrayBuffer(16);
      const tap = new SyncWritableTap(buffer);
      assertThrows(
        () => type.writeSync(tap, "Z"),
        Error,
        "Invalid value",
      );
    });

    it("matches encoded enum buffers via sync taps", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const bufA = type.toSyncBuffer("A");
      const bufB = type.toSyncBuffer("B");
      assertEquals(
        type.matchSync(new SyncReadableTap(bufA), new SyncReadableTap(bufB)),
        -1,
      );
      assertEquals(
        type.matchSync(new SyncReadableTap(bufA), new SyncReadableTap(bufA)),
        0,
      );
    });
  });

  describe("schema resolution", () => {
    it("creates resolvers when writer symbols are compatible", async () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
        aliases: ["letters"],
      });
      const writer = createEnum({
        name: "letters",
        symbols: ["C", "A"],
      });

      const resolver = reader.createResolver(writer);
      const buffer = await writer.toBuffer("A");
      const tap = new Tap(buffer);

      assertEquals(await resolver.read(tap), "A");
    });

    it("reads resolver values synchronously when symbols match", () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
        aliases: ["letters"],
      });
      const writer = createEnum({
        name: "letters",
        symbols: ["C", "A"],
      });
      const resolver = reader.createResolver(writer);
      const buffer = writer.toSyncBuffer("A");
      assertEquals(resolver.readSync(new SyncReadableTap(buffer)), "A");
    });

    // The specification: "if the writer's symbol is not present in the reader's
    // enum and the reader has a default value, then that value is used,
    // otherwise an error is signalled." That is about the symbol of a value.
    describe("when the reader lacks a symbol and has no default", () => {
      const reader = createEnum({ name: "Letter", symbols: ["A", "B"] });
      const writer = createEnum({ name: "Letter", symbols: ["C", "A"] });
      const resolver = reader.createResolver(writer);
      const message =
        "Symbol C is not in the reader's enum Letter, which has no default.";

      it("reads the other symbols", async () => {
        const tap = new Tap(await writer.toBuffer("A"));
        assertEquals(await resolver.read(tap), "A");
      });

      it("reads the other symbols synchronously", () => {
        const tap = new SyncReadableTap(writer.toSyncBuffer("A"));
        assertEquals(resolver.readSync(tap), "A");
      });

      it("throws for a value with that symbol", async () => {
        const tap = new Tap(await writer.toBuffer("C"));
        await assertRejects(() => resolver.read(tap), Error, message);
      });

      it("throws for a value with that symbol synchronously", () => {
        const tap = new SyncReadableTap(writer.toSyncBuffer("C"));
        assertThrows(() => resolver.readSync(tap), Error, message);
      });
    });

    it("throws when writer name is not acceptable", () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      const writer = createEnum({
        name: "Number",
        symbols: ["One", "Two"],
      });

      assertThrows(() => reader.createResolver(writer));
    });

    it("creates resolvers with default when writer symbols are partially compatible", async () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B", "D"],
        default: "D",
      });
      const writer = createEnum({
        name: "Letter",
        symbols: ["A", "C"],
      });

      const resolver = reader.createResolver(writer);
      const bufferA = await writer.toBuffer("A");
      const tapA = new Tap(bufferA);
      assertEquals(await resolver.read(tapA), "A");

      const bufferC = await writer.toBuffer("C");
      const tapC = new Tap(bufferC);
      assertEquals(await resolver.read(tapC), "D");
    });

    it("reads resolver values synchronously using default branch", () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B", "D"],
        default: "D",
      });
      const writer = createEnum({
        name: "Letter",
        symbols: ["X", "Y"],
      });
      const resolver = reader.createResolver(writer);
      const bufferX = writer.toSyncBuffer("X");
      assertEquals(resolver.readSync(new SyncReadableTap(bufferX)), "D");
    });

    it("reads resolver values synchronously with mixed symbol support", () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B", "D"],
        default: "D",
      });
      const writer = createEnum({
        name: "Letter",
        symbols: ["A", "X"],
      });
      const resolver = reader.createResolver(writer);

      // Test case where writer symbol IS in reader indices (A)
      const bufferA = writer.toSyncBuffer("A");
      assertEquals(resolver.readSync(new SyncReadableTap(bufferA)), "A");

      // Test case where writer symbol is NOT in reader indices (X) - falls back to default
      const bufferX = writer.toSyncBuffer("X");
      assertEquals(resolver.readSync(new SyncReadableTap(bufferX)), "D");
    });

    it("uses default for all unknown writer symbols", async () => {
      const reader = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
        default: "B",
      });
      const writer = createEnum({
        name: "Letter",
        symbols: ["X", "Y"],
      });

      const resolver = reader.createResolver(writer);
      const bufferX = await writer.toBuffer("X");
      const tapX = new Tap(bufferX);
      assertEquals(await resolver.read(tapX), "B");

      const bufferY = await writer.toBuffer("Y");
      const tapY = new Tap(bufferY);
      assertEquals(await resolver.read(tapY), "B");
    });
  });

  describe("cloning and comparison", () => {
    it("clones valid values", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      assertEquals(type.cloneFromValue("A"), "A");
      assertThrows(() => type.cloneFromValue("C"));
    });

    it("compares according to symbol order", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      assertEquals(type.compare("A", "B"), -1);
      assertEquals(type.compare("B", "A"), 1);
    });

    it("generates random values from the symbol set", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const value = type.random();
      assert(type.getSymbols().includes(value));
    });

    it("throws when comparing invalid values", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      assertThrows(
        () => type.compare("A", "C"),
        Error,
        "Cannot compare values not present in the enum.",
      );
    });
  });

  describe("match operations", () => {
    it("should match encoded enum buffers correctly", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });

      const buf1 = await type.toBuffer("A"); // index 0
      const buf2 = await type.toBuffer("B"); // index 1
      const buf3 = await type.toBuffer("C"); // index 2

      assertEquals(await type.match(new Tap(buf1), new Tap(buf1)), 0); // A == A
      assertEquals(await type.match(new Tap(buf1), new Tap(buf2)), -1); // A < B
      assertEquals(await type.match(new Tap(buf2), new Tap(buf1)), 1); // B > A
      assertEquals(await type.match(new Tap(buf1), new Tap(buf3)), -1); // A < C
    });

    it("throws when writing invalid value directly", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A"],
      });
      const buffer = new ArrayBuffer(1);
      const tap = new Tap(buffer);
      const error = await assertRejects(
        async () => await type.write(tap, "B"),
        Error,
        "Invalid value: 'B' for type:",
      );
      // The message shows the enum's full schema, like other named types.
      assert(error.message.includes('"symbols": [\n    "A"\n  ]'));
    });
  });

  describe("error handling", () => {
    it("calls super createResolver for non-enum types", () => {
      const type = createEnum({
        name: "Test",
        symbols: ["A"],
      });
      const intType = new IntType();
      assertThrows(() => type.createResolver(intType));
    });
  });

  describe("validation disabled", () => {
    it("writes valid values without validation", async () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B", "C"],
        validate: false,
      });
      const buffer = new ArrayBuffer(16);
      const tap = new Tap(buffer);
      await type.write(tap, "B");
      tap._testOnlyResetPos();
      const value = await type.read(tap);
      assertEquals(value, "B");
    });

    it("throws when writing invalid values even without validation", async () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      const buffer = new ArrayBuffer(16);
      const tap = new Tap(buffer);
      await assertRejects(
        async () => await type.write(tap, "Z"),
        Error,
        "Invalid value",
      );
    });

    it("writes valid values synchronously without validation", () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B", "C"],
        validate: false,
      });
      const buffer = new ArrayBuffer(16);
      const writeTap = new SyncWritableTap(buffer);
      type.writeSync(writeTap, "B");
      const readTap = new SyncReadableTap(buffer);
      const value = type.readSync(readTap);
      assertEquals(value, "B");
    });

    it("throws when writeSync receives invalid value even without validation", () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      const buffer = new ArrayBuffer(16);
      const tap = new SyncWritableTap(buffer);
      assertThrows(
        () => type.writeSync(tap, "Z"),
        Error,
        "Invalid value",
      );
    });

    it("toBuffer works without validation for valid values", async () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      const buffer = await type.toBuffer("A");
      const value = await type.fromBuffer(buffer);
      assertEquals(value, "A");
    });

    it("toBuffer throws for invalid values even without validation", async () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      await assertRejects(
        async () => await type.toBuffer("Z"),
        Error,
        "Invalid value",
      );
    });

    it("toSyncBuffer works without validation for valid values", () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      const buffer = type.toSyncBuffer("A");
      const value = type.fromSyncBuffer(buffer);
      assertEquals(value, "A");
    });

    it("toSyncBuffer throws for invalid values even without validation", () => {
      const resolved = resolveNames({ name: "Letter" });
      const type = new EnumType({
        ...resolved,
        symbols: ["A", "B"],
        validate: false,
      });
      assertThrows(
        () => type.toSyncBuffer("Z"),
        Error,
        "Invalid value",
      );
    });
  });

  describe("unchecked write methods", () => {
    it("writeUnchecked writes valid values", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = new ArrayBuffer(16);
      const writeTap = new Tap(buffer);
      await type.writeUnchecked(writeTap, "C");
      const readTap = new Tap(buffer);
      const value = await type.read(readTap);
      assertEquals(value, "C");
    });

    it("writeUnchecked throws for invalid values", async () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      const buffer = new ArrayBuffer(16);
      const tap = new Tap(buffer);
      await assertRejects(
        async () => await type.writeUnchecked(tap, "Z"),
        Error,
        "Invalid value",
      );
    });

    it("writeSyncUnchecked writes valid values", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B", "C"],
      });
      const buffer = new ArrayBuffer(16);
      const writeTap = new SyncWritableTap(buffer);
      type.writeSyncUnchecked(writeTap, "C");
      const readTap = new SyncReadableTap(buffer);
      const value = type.readSync(readTap);
      assertEquals(value, "C");
    });

    it("writeSyncUnchecked throws for invalid values", () => {
      const type = createEnum({
        name: "Letter",
        symbols: ["A", "B"],
      });
      const buffer = new ArrayBuffer(16);
      const tap = new SyncWritableTap(buffer);
      assertThrows(
        () => type.writeSyncUnchecked(tap, "Z"),
        Error,
        "Invalid value",
      );
    });
  });
});

describe("EnumType.schemaJSON", () => {
  it("writes the definition and records the name the first time", () => {
    const type = createType({ type: "enum", name: "a.N", symbols: ["X"] });
    assertInstanceOf(type, EnumType);
    const scope = new SchemaJSONScope();

    assertEquals(type.schemaJSON(scope), {
      name: "a.N",
      type: "enum",
      symbols: ["X"],
    });
    assertEquals([...scope.defined.keys()], ["a.N"]);
  });

  it("writes the full name once the scope defines it", () => {
    const type = createType({ type: "enum", name: "a.N", symbols: ["X"] });
    const scope = new SchemaJSONScope();
    type.schemaJSON(scope);

    assertEquals(type.schemaJSON(scope), "a.N");
  });

  it("writes an empty namespace under a namespaced scope", () => {
    const type = createType({ type: "enum", name: "N", symbols: ["X"] });
    const scope = new SchemaJSONScope();
    scope.namespace = "x";

    assertEquals(type.schemaJSON(scope), {
      name: "N",
      namespace: "",
      type: "enum",
      symbols: ["X"],
    });
  });

  it("writes aliases as full names", () => {
    const type = createType({
      type: "enum",
      name: "a.N",
      aliases: ["Old"],
      symbols: ["X"],
    });
    assertEquals(type.schemaJSON(new SchemaJSONScope()), {
      name: "a.N",
      type: "enum",
      aliases: ["a.Old"],
      symbols: ["X"],
    });
  });

  it("starts a new scope on each toJSON call", () => {
    const type = createType({ type: "enum", name: "a.N", symbols: ["X"] });
    assertEquals(type.toJSON(), { name: "a.N", type: "enum", symbols: ["X"] });
    assertEquals(type.toJSON(), { name: "a.N", type: "enum", symbols: ["X"] });
  });
});

describe("EnumType defaults", () => {
  it("writes and reads a default as its symbol", () => {
    const type = createType({ type: "enum", name: "E", symbols: ["A", "B"] });
    assertEquals(type.defaultToJSON("B"), "B");
    assertEquals(type.defaultFromJSON("B"), "B");
  });
});

describe("EnumType.createResolver with ignoreNamespaces", () => {
  const writer = createType({ type: "enum", name: "a.Kind", symbols: ["X"] });
  const reader = createType({
    type: "enum",
    name: "b.Kind",
    symbols: ["X", "Y"],
  });
  const bytes = writer.toSyncBuffer("X");

  it("refuses another namespace by default", () => {
    assertThrows(() => reader.createResolver(writer), Error, "a.Kind");
    assertThrows(
      () =>
        reader.createResolver(
          writer,
          new RecordResolverCache({ ignoreNamespaces: false }),
        ),
      Error,
      "a.Kind",
    );
  });

  it("matches the unqualified name", async () => {
    const resolver = reader.createResolver(
      writer,
      new RecordResolverCache({ ignoreNamespaces: true }),
    );
    assertEquals(resolver.readSync(new SyncReadableTap(bytes)), "X");
    assertEquals(await resolver.read(new ReadableTap(bytes)), "X");
  });

  it("matches an alias by its unqualified name", () => {
    const aliased = createType({
      type: "enum",
      name: "c.Sort",
      aliases: ["d.Kind"],
      symbols: ["X"],
    });
    const resolver = aliased.createResolver(
      writer,
      new RecordResolverCache({ ignoreNamespaces: true }),
    );
    assertEquals(resolver.readSync(new SyncReadableTap(bytes)), "X");
  });

  it("still refuses another unqualified name", () => {
    const other = createType({ type: "enum", name: "b.Sort", symbols: ["X"] });
    assertThrows(
      () =>
        other.createResolver(
          writer,
          new RecordResolverCache({ ignoreNamespaces: true }),
        ),
      Error,
      "a.Kind",
    );
  });

  it("passes the option on to a writer's union", () => {
    const union = createType(["null", {
      type: "enum",
      name: "a.Kind",
      symbols: ["X"],
    }]);
    const resolver = reader.createResolver(
      union,
      new RecordResolverCache({ ignoreNamespaces: true }),
    );
    assertEquals(
      resolver.readSync(
        new SyncReadableTap(union.toSyncBuffer({ "a.Kind": "X" })),
      ),
      "X",
    );
    assertThrows(() => reader.createResolver(union));
  });
});
