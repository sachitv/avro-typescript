import { resolveNames } from "../resolve_names.ts";
import {
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { SchemaJSONScope } from "../../schema_json_scope.ts";
import {
  getBranchTypeName,
  UnionType,
  type UnionValue,
} from "../union_type.ts";
import { createRecord } from "./record_test_utils.ts";
import { StringType } from "../../primitive/string_type.ts";
import { IntType } from "../../primitive/int_type.ts";
import { LongType } from "../../primitive/long_type.ts";
import { FloatType } from "../../primitive/float_type.ts";
import { DoubleType } from "../../primitive/double_type.ts";
import { BooleanType } from "../../primitive/boolean_type.ts";
import { NullType } from "../../primitive/null_type.ts";
import { BytesType } from "../../primitive/bytes_type.ts";
import { RecordType } from "../record_type.ts";
import { ArrayType } from "../array_type.ts";
import { EnumType } from "../enum_type.ts";
import { MapType } from "../map_type.ts";
import { FixedType } from "../fixed_type.ts";
import { type JSONType, Type } from "../../type.ts";
import type { Resolver } from "../../resolver.ts";
import { TestTap as Tap } from "../../../serialization/test/test_tap.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../../serialization/tap.ts";
import {
  SyncReadableTap,
  type SyncReadableTapLike,
  SyncWritableTap,
  type SyncWritableTapLike,
} from "../../../serialization/tap_sync.ts";
import { ValidationError } from "../../error.ts";
import { LogicalType } from "../../logical/logical_type.ts";
import { RecordResolverCache } from "../record_resolver_cache.ts";
import { ReadableTap } from "../../../serialization/tap.ts";

describe("UnionType.createResolver with clashing aliases", () => {
  const record = (name: string, ...aliases: string[]) =>
    createRecord({
      name,
      aliases,
      fields: [{ name: "f", type: new IntType() }],
    });
  const writer = record("B");

  it("refuses a name that is also an alias of another branch", () => {
    const reader = new UnionType({ types: [record("A", "B"), record("B")] });
    assertThrows(
      () => reader.createResolver(writer),
      Error,
      "Cannot tell which type of the union to read B as: it is a name or an alias of A and B.",
    );
  });

  it("refuses a name that is an alias of two branches", () => {
    const reader = new UnionType({
      types: [record("A", "B"), record("C", "B")],
    });
    assertThrows(
      () => reader.createResolver(writer),
      Error,
      "it is a name or an alias of A and C.",
    );
  });

  it("accepts a name that fits one branch", () => {
    const reader = new UnionType({ types: [record("A", "B"), record("C")] });
    const tap = new SyncReadableTap(writer.toSyncBuffer({ f: 7 }));
    assertEquals(reader.createResolver(writer).readSync(tap), { A: { f: 7 } });
  });
});

describe("UnionType", () => {
  describe("null union handling", () => {
    /*
     * Union Structure:
     * Union
     * ├── null
     * └── string
     */
    const nullType = new NullType();
    const stringType = new StringType();
    const unionType = new UnionType({ types: [nullType, stringType] });

    describe("check", () => {
      it("handles null values", () => {
        assertEquals(unionType.check(null), true);
        assertEquals(unionType.check({ string: "test" }), true);
        assertEquals(unionType.check({ null: null }), false); // null is not wrapped
        assertEquals(unionType.check({ null: "value" }), false); // {null: value} should be rejected
      });
    });

    describe("toBuffer", () => {
      it("serializes and deserializes null", async () => {
        const buf = await unionType.toBuffer(null);
        const tap = new Tap(buf);
        const result = await unionType.read(tap);
        assertEquals(result, null);
      });
    });

    describe("clone", () => {
      it("handles null", () => {
        const cloned = unionType.cloneFromValue(null);
        assertEquals(cloned, null);
      });

      it("handles null branch with undefined value", () => {
        const cloned = unionType.cloneFromValue({ null: undefined });
        assertEquals(cloned, null);
      });
    });

    describe("compare", () => {
      it("handles null", () => {
        assertEquals(unionType.compare(null, { string: "a" }), -1);
        assertEquals(unionType.compare({ string: "a" }, null), 1);
        assertEquals(unionType.compare(null, null), 0);
      });
    });

    describe("random", () => {
      it("generates null for null branch", () => {
        const originalRandom = Math.random;
        Math.random = () => 0; // Select first branch, which is null
        try {
          const result = unionType.random();
          assertEquals(result, null);
        } finally {
          Math.random = originalRandom;
        }
      });
    });

    describe("write", () => {
      it("throws for non-undefined value in null branch", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          // deno-lint-ignore no-explicit-any
          () => unionType.write(tap, { null: "value" } as any),
          Error,
          "Invalid value:",
        );
      });
    });

    describe("createResolver", () => {
      it("creates resolver for null branch", async () => {
        const nullType = new NullType();
        const resolver = unionType.createResolver(nullType);
        const buf = await unionType.toBuffer(null);
        const tap = new Tap(buf);
        const result = await resolver.read(tap);
        assertEquals(result, null);
      });
    });

    describe("match", () => {
      it("handles null in union buffers", async () => {
        const buf1 = await unionType.toBuffer(null);
        const buf2 = await unionType.toBuffer(null);
        const buf3 = await unionType.toBuffer({ string: "a" });
        assertEquals(await unionType.match(new Tap(buf1), new Tap(buf2)), 0);
        assertEquals(await unionType.match(new Tap(buf1), new Tap(buf3)), -1);
        assertEquals(await unionType.match(new Tap(buf3), new Tap(buf1)), 1);
      });
    });
  });
  describe("basic union with string and int", () => {
    /*
     * Union Structure:
     * Union
     * ├── string
     * └── int
     */
    const stringType = new StringType();
    const intType = new IntType();
    const unionType = new UnionType({ types: [stringType, intType] });

    describe("check", () => {
      it("validates union values", () => {
        assertEquals(unionType.check({ string: "hello" }), true);
        assertEquals(unionType.check({ int: 42 }), true);
        assertEquals(unionType.check(null), false); // no null branch
        assertEquals(unionType.check("hello"), false); // not wrapped
        assertEquals(unionType.check({}), false); // empty object
        assertEquals(unionType.check({ unknown: "value" }), false); // unknown branch
        assertEquals(unionType.check({ string: 123 }), false); // wrong type in branch
      });

      it("calls errorHook for invalid values", () => {
        let errorCalled = false;
        const errorHook = () => {
          errorCalled = true;
        };
        assertEquals(unionType.check("invalid", errorHook), false);
        assertEquals(errorCalled, true);
      });

      it("calls errorHook for null in union without null", () => {
        let errorCalled = false;
        const errorHook = () => {
          errorCalled = true;
        };
        assertEquals(unionType.check(null, errorHook), false);
        assertEquals(errorCalled, true);
      });

      it("calls errorHook for objects with multiple keys", () => {
        let errorCalled = false;
        const errorHook = () => {
          errorCalled = true;
        };
        assertEquals(
          unionType.check({ string: "test", int: 123 }, errorHook),
          false,
        );
        assertEquals(errorCalled, true);
      });

      it("calls errorHook for objects with 'null' key", () => {
        let errorCalled = false;
        const errorHook = () => {
          errorCalled = true;
        };
        assertEquals(unionType.check({ null: "value" }, errorHook), false);
        assertEquals(errorCalled, true);
      });

      it("calls errorHook for unknown branch names", () => {
        let errorCalled = false;
        const errorHook = () => {
          errorCalled = true;
        };
        assertEquals(unionType.check({ unknown: "value" }, errorHook), false);
        assertEquals(errorCalled, true);
      });

      it("calls errorHook with extended path for invalid branch value", () => {
        let capturedPath: string[] | undefined;
        let capturedValue: unknown;
        const errorHook = (path: string[], value: unknown) => {
          capturedPath = path;
          capturedValue = value;
        };
        assertEquals(unionType.check({ string: 123 }, errorHook), false);
        assertEquals(capturedPath, ["string"]);
        assertEquals(capturedValue, 123);
      });
    });

    describe("toBuffer", () => {
      it("serializes with toBuffer and deserializes with read", async () => {
        const testValues = [
          { string: "hello" },
          { int: 42 },
          { string: "" },
          { int: 0 },
        ];

        for (const value of testValues) {
          const buf = await unionType.toBuffer(value);
          const tap = new Tap(buf);
          const result = await unionType.read(tap);
          assertEquals(result, value);
        }
      });
    });

    describe("write", () => {
      it("round-trips with read", async () => {
        const buf = new ArrayBuffer(100);
        const writeTap = new Tap(buf);
        const value = { string: "test" };
        await unionType.write(writeTap, value);
        const readTap = new Tap(buf);
        const result = await unionType.read(readTap);
        assertEquals(result, value);
      });

      it("throws for null in union without null", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          () => unionType.write(tap, null),
          Error,
          "Invalid value: 'null' for type:",
        );
      });

      it("throws for array value", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          // deno-lint-ignore no-explicit-any
          () => unionType.write(tap, [1, 2, 3] as any),
          Error,
          "Invalid value:",
        );
      });

      it("throws for object with multiple keys", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          // deno-lint-ignore no-explicit-any
          () => unionType.write(tap, { string: "test", int: 123 } as any),
          Error,
          "Invalid value:",
        );
      });

      it("throws for unknown branch name", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          // deno-lint-ignore no-explicit-any
          () => unionType.write(tap, { unknown: "value" } as any),
          Error,
          "Invalid value:",
        );
      });

      it("throws for undefined branch value in non-null branch", async () => {
        const buf = new ArrayBuffer(10);
        const tap = new Tap(buf);
        await assertRejects(
          // deno-lint-ignore no-explicit-any
          () => unionType.write(tap, { string: undefined } as any),
          Error,
          "Invalid value:",
        );
      });
    });

    describe("read", () => {
      it("throws for invalid union index", async () => {
        // Create a buffer with an invalid index (e.g., 999)
        const buf = new ArrayBuffer(10);
        const writeTap = new Tap(buf);
        await writeTap.writeLong(999n); // Invalid index
        const readTap = new Tap(buf);
        await assertRejects(
          async () => await unionType.read(readTap),
          Error,
          "Invalid union index: 999",
        );
      });
    });

    describe("skip", () => {
      it("skips union values", async () => {
        const value = { int: 123 };
        const buffer = await unionType.toBuffer(value);
        const tap = new Tap(buffer);
        const posBefore = tap.getPos();
        await unionType.skip(tap);
        const posAfter = tap.getPos();
        assertEquals(posAfter - posBefore, buffer.byteLength);
      });
    });

    describe("clone", () => {
      it("deep clones union values", () => {
        const original = { string: "test" };
        const cloned = unionType.cloneFromValue(original);
        assertEquals(cloned, original);
        assertEquals(cloned === original, false); // different objects
      });

      it("throws for null in union without null", () => {
        assertThrows(
          () => unionType.cloneFromValue(null),
          Error,
          "Cannot clone null for a union without null branch.",
        );
      });
    });

    describe("compare", () => {
      it("compares union values", () => {
        assertEquals(unionType.compare({ string: "a" }, { string: "b" }), -1);
        assertEquals(unionType.compare({ int: 1 }, { int: 2 }), -1);
        assertEquals(unionType.compare({ string: "a" }, { int: 1 }), -1); // string before int
        assertEquals(unionType.compare({ int: 1 }, { string: "a" }), 1);
        assertEquals(unionType.compare({ string: "a" }, { string: "a" }), 0);
      });
    });

    describe("random", () => {
      it("generates valid union values", () => {
        for (let i = 0; i < 10; i++) {
          const rand = unionType.random();
          assertEquals(unionType.check(rand), true);
        }
      });
    });

    describe("toJSON", () => {
      it("returns array of type JSONs", () => {
        assertEquals(unionType.toJSON(), ["string", "int"]);
      });
    });

    describe("getTypes", () => {
      it("returns the branch types", () => {
        const types = unionType.getTypes();
        assertEquals(types.length, 2);
        assertEquals(types[0], stringType);
        assertEquals(types[1], intType);
      });
    });

    describe("match", () => {
      it("compares encoded union buffers", async () => {
        const buf1 = await unionType.toBuffer({ string: "a" });
        const buf2 = await unionType.toBuffer({ string: "a" });
        const buf3 = await unionType.toBuffer({ int: 1 });
        assertEquals(await unionType.match(new Tap(buf1), new Tap(buf2)), 0);
        assertEquals(await unionType.match(new Tap(buf1), new Tap(buf3)), -1);
        assertEquals(await unionType.match(new Tap(buf3), new Tap(buf1)), 1);
      });
    });

    describe("createResolver", () => {
      it("creates resolver for same union type", async () => {
        const resolver = unionType.createResolver(unionType);
        const value = { string: "test" };
        const buffer = await unionType.toBuffer(value);
        const tap = new Tap(buffer);
        const result = await resolver.read(tap);
        assertEquals(result, value);
      });

      it("creates resolver for union to union", async () => {
        const writerUnion = new UnionType({ types: [intType, stringType] }); // different order
        const resolver = unionType.createResolver(writerUnion);
        const writerValue = { int: 42 }; // index 0 in writer
        const buffer = await writerUnion.toBuffer(writerValue);
        const tap = new Tap(buffer);
        const result = await resolver.read(tap);
        assertEquals(result, { int: 42 }); // should map to reader's int branch
      });

      it("throws for incompatible writer type", () => {
        const doubleType = new (class extends IntType {
          override toJSON() {
            return "double";
          }
        })();
        assertThrows(
          () => unionType.createResolver(doubleType),
          Error,
          "Schema evolution not supported",
        );
      });

      it("creates resolver for compatible branch type", async () => {
        const resolver = unionType.createResolver(stringType);
        const buf = await stringType.toBuffer("test");
        const tap = new Tap(buf);
        const result = await resolver.read(tap);
        assertEquals(result, { string: "test" });
      });

      it("reads branch resolver synchronously", () => {
        const resolver = unionType.createResolver(stringType);
        const buffer = stringType.toSyncBuffer("sync");
        assertEquals(resolver.readSync(new SyncReadableTap(buffer)), {
          string: "sync",
        });
      });

      it("UnionFromUnionResolver throws for invalid index", async () => {
        const resolver = unionType.createResolver(unionType);
        // Create buffer with invalid index 999
        const buf = new ArrayBuffer(10);
        const writeTap = new Tap(buf);
        await writeTap.writeLong(999n);
        const readTap = new Tap(buf);
        await assertRejects(
          async () => await resolver.read(readTap),
          Error,
          "Invalid union index: 999",
        );
      });

      it("reads union-to-union resolver synchronously", () => {
        const resolver = unionType.createResolver(unionType);
        const buffer = unionType.toSyncBuffer({ string: "sync" });
        assertEquals(resolver.readSync(new SyncReadableTap(buffer)), {
          string: "sync",
        });
      });
    });
  });

  describe("union with array and record of `array of ints` and string", () => {
    /*
     * Union Structure:
     * Union
     * ├── array<int>
     * └── Record
     *     ├── numbers: array<int>
     *     └── text: string
     */
    const arrayType = new ArrayType({ items: new IntType() });
    const recordType = new RecordType({
      fullName: "ComplexRecord",
      namespace: "",
      aliases: [],
      fields: [
        { name: "numbers", type: new ArrayType({ items: new IntType() }) },
        { name: "text", type: new StringType() },
      ],
    });
    const unionType = new UnionType({ types: [arrayType, recordType] });

    it("should validate complex union values", () => {
      assertEquals(unionType.check({ array: [1, 2, 3] }), true);
      assertEquals(
        unionType.check({ ComplexRecord: { numbers: [4, 5], text: "test" } }),
        true,
      );
    });

    it("should serialize and deserialize complex unions", async () => {
      const value = { ComplexRecord: { numbers: [1, 2], text: "hello" } };
      const buf = await unionType.toBuffer(value);
      const tap = new Tap(buf);
      const result = await unionType.read(tap);
      assertEquals(result, value);
    });
  });

  describe("union with record and integer", () => {
    /*
     * Union Structure:
     * Union
     * ├── Record
     * │   ├── id: int
     * │   └── name: string
     * └── int
     */
    const recordType = new RecordType({
      fullName: "TestRecord",
      namespace: "",
      aliases: [],
      fields: [
        { name: "id", type: new IntType() },
        { name: "name", type: new StringType() },
      ],
    });
    const intType = new IntType();
    const unionType = new UnionType({ types: [recordType, intType] });

    it("should validate record in union", () => {
      const recordValue = { id: 1, name: "test" };
      assertEquals(unionType.check({ TestRecord: recordValue }), true);
      assertEquals(unionType.check({ int: 42 }), true);
    });

    it("should serialize and deserialize record in union", async () => {
      const recordValue = { id: 1, name: "test" };
      const value = { TestRecord: recordValue };
      const buf = await unionType.toBuffer(value);
      const tap = new Tap(buf);
      const result = await unionType.read(tap);
      assertEquals(result, value);
    });

    it("should deserialize compiled record and primitive branches synchronously", () => {
      const recordValue = { TestRecord: { id: 1, name: "test" } };
      assertEquals(
        unionType.fromSyncBuffer(unionType.toSyncBuffer(recordValue)),
        recordValue,
      );

      const intValue = { int: 42 };
      assertEquals(
        unionType.fromSyncBuffer(unionType.toSyncBuffer(intValue)),
        intValue,
      );
    });
  });

  describe("union with a branch named __proto__", () => {
    // `__proto__` is a valid Avro name; the wrapped value must carry it as an
    // own property, never by invoking the legacy prototype setter.
    const protoRecord = createRecord({
      name: "__proto__",
      fields: [{ name: "id", type: new IntType() }],
    });
    const unionType = new UnionType({
      types: [new NullType(), protoRecord],
    });

    it("wraps the branch as an own property synchronously", () => {
      const value: UnionValue = {};
      Object.defineProperty(value, "__proto__", {
        configurable: true,
        enumerable: true,
        value: { id: 7 },
        writable: true,
      });
      const decoded = unionType.fromSyncBuffer(
        unionType.toSyncBuffer(value),
      ) as Record<string, unknown>;
      assertEquals(Object.hasOwn(decoded, "__proto__"), true);
      assertEquals(
        Object.getOwnPropertyDescriptor(decoded, "__proto__")!.value,
        { id: 7 },
      );
      assertEquals(Object.getPrototypeOf(decoded), Object.prototype);
    });

    it("wraps the branch as an own property asynchronously", async () => {
      const value: UnionValue = {};
      Object.defineProperty(value, "__proto__", {
        configurable: true,
        enumerable: true,
        value: { id: 9 },
        writable: true,
      });
      const buf = await unionType.toBuffer(value);
      const decoded = await unionType.read(new Tap(buf)) as Record<
        string,
        unknown
      >;
      assertEquals(Object.hasOwn(decoded, "__proto__"), true);
      assertEquals(
        Object.getOwnPropertyDescriptor(decoded, "__proto__")!.value,
        { id: 9 },
      );
      assertEquals(Object.getPrototypeOf(decoded), Object.prototype);
    });
  });

  describe("union with array of ints and string", () => {
    /*
     * Union Structure:
     * Union
     * ├── array<int>
     * └── string
     */
    const arrayType = new ArrayType({ items: new IntType() });
    const stringType = new StringType();
    const unionType = new UnionType({ types: [arrayType, stringType] });

    it("should validate array in union", () => {
      assertEquals(unionType.check({ array: [1, 2, 3] }), true);
      assertEquals(unionType.check({ string: "test" }), true);
    });

    it("should serialize and deserialize array in union", async () => {
      const value = { array: [1, 2, 3] };
      const buf = await unionType.toBuffer(value);
      const tap = new Tap(buf);
      const result = await unionType.read(tap);
      assertEquals(result, value);
    });
  });

  describe("union of union", () => {
    /*
     * Note: Unions cannot be directly nested in Avro.
     * This test ensures that attempting to create a union containing another union throws an error.
     */
    it("should not be allowed", () => {
      const innerUnion = new UnionType({ types: [new StringType()] });
      assertThrows(
        () => new UnionType({ types: [innerUnion] }),
        Error,
        "Unions cannot be directly nested.",
      );
    });
  });

  describe("union with British and American addresses", () => {
    /*
     * This test block demonstrates a complex union structure for addresses.
     *
     * In the UK, postal codes (pin codes) are alphanumeric strings of fixed length,
     * typically 7 characters (e.g., "SW1A1AA" for London). Here, we model it as a
     * fixed binary type of 7 bytes.
     *
     * In the US, ZIP codes can be either 5 digits (standard) or 9 digits (ZIP+4).
     * We use a nested union to represent this: ShortZip (5 bytes) or LongZip (9 bytes).
     *
     * Union Structure:
     * AddressUnion
     * ├── BritishAddress (Record)
     * │   └── pinCode: Fixed(7)
     * └── AmericanAddress (Record)
     *     └── zip: ZipUnion
     *         ├── ShortZip: Fixed(5)
     *         └── LongZip: Fixed(9)
     */
    const shortZip = new FixedType({
      fullName: "ShortZip",
      namespace: "",
      aliases: [],
      size: 5,
    });
    const longZip = new FixedType({
      fullName: "LongZip",
      namespace: "",
      aliases: [],
      size: 9,
    });
    const zipUnion = new UnionType({ types: [shortZip, longZip] });
    const americanAddress = new RecordType({
      fullName: "AmericanAddress",
      namespace: "",
      aliases: [],
      fields: [
        { name: "zip", type: zipUnion },
      ],
    });
    const britishPin = new FixedType({
      fullName: "BritishPin",
      namespace: "",
      aliases: [],
      size: 7,
    });
    const britishAddress = new RecordType({
      fullName: "BritishAddress",
      namespace: "",
      aliases: [],
      fields: [
        { name: "pinCode", type: britishPin },
      ],
    });
    const addressUnion = new UnionType({
      types: [britishAddress, americanAddress],
    });

    it("should serialize and deserialize British address", async () => {
      const pinBytes = new Uint8Array([83, 87, 49, 65, 49, 65, 65]); // "SW1A1AA"
      const value = { BritishAddress: { pinCode: pinBytes } };
      const buf = await addressUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await addressUnion.read(tap);
      assertEquals(result, value);
    });

    it("should serialize and deserialize American address with short zip", async () => {
      const zipBytes = new Uint8Array([49, 50, 51, 52, 53]); // "12345"
      const value = { AmericanAddress: { zip: { ShortZip: zipBytes } } };
      const buf = await addressUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await addressUnion.read(tap);
      assertEquals(result, value);
    });

    it("should serialize and deserialize American address with long zip", async () => {
      const zipBytes = new Uint8Array([49, 50, 51, 52, 53, 54, 55, 56, 57]); // "123456789"
      const value = { AmericanAddress: { zip: { LongZip: zipBytes } } };
      const buf = await addressUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await addressUnion.read(tap);
      assertEquals(result, value);
    });
  });

  describe("union of all types", () => {
    /*
     * Union Structure:
     * Union
     * ├── int
     * ├── long
     * ├── float
     * ├── double
     * ├── string
     * ├── boolean
     * ├── null
     * ├── bytes
     * ├── Record
     * │   └── value: string
     * ├── array<int>
     * ├── Enum
     * ├── Map<string>
     * └── Fixed(4)
     */
    const intType = new IntType();
    const longType = new LongType();
    const floatType = new FloatType();
    const doubleType = new DoubleType();
    const stringType = new StringType();
    const booleanType = new BooleanType();
    const nullType = new NullType();
    const bytesType = new BytesType();
    const recordType = new RecordType({
      fullName: "TestRecord",
      namespace: "",
      aliases: [],
      fields: [{ name: "value", type: new StringType() }],
    });
    const arrayType = new ArrayType({ items: new IntType() });
    const enumType = new EnumType({
      fullName: "TestEnum",
      namespace: "",
      aliases: [],
      symbols: ["A", "B"],
    });
    const mapType = new MapType({ values: new StringType() });
    const fixedType = new FixedType({
      fullName: "TestFixed",
      namespace: "",
      aliases: [],
      size: 4,
    });
    const allTypesUnion = new UnionType({
      types: [
        intType,
        longType,
        floatType,
        doubleType,
        stringType,
        booleanType,
        nullType,
        bytesType,
        recordType,
        arrayType,
        enumType,
        mapType,
        fixedType,
      ],
    });

    it("round-trips int", async () => {
      const value = { int: 42 };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips long", async () => {
      const value = { long: 42n };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips float", async () => {
      const value = { float: 2.0 };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips double", async () => {
      const value = { double: 3.14 };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips string", async () => {
      const value = { string: "hello" };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips boolean", async () => {
      const value = { boolean: true };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips null", async () => {
      const value = null;
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips bytes", async () => {
      const value = { bytes: new Uint8Array([1, 2, 3]) };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips record", async () => {
      const value = { TestRecord: { value: "test" } };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips array", async () => {
      const value = { array: [1, 2, 3] };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips enum", async () => {
      const value = { TestEnum: "A" };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips map", async () => {
      const value = { map: new Map([["key", "value"]]) };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });

    it("round-trips fixed", async () => {
      const value = { TestFixed: new Uint8Array([1, 2, 3, 4]) };
      const buf = await allTypesUnion.toBuffer(value);
      const tap = new Tap(buf);
      const result = await allTypesUnion.read(tap);
      assertEquals(result, value);
    });
  });

  describe("other error cases", () => {
    it("should throw on empty types array", () => {
      assertThrows(
        () => new UnionType({ types: [] }),
        Error,
        "UnionType requires at least one branch type.",
      );
    });

    it("should throw on non-array types", () => {
      assertThrows(
        () =>
          new UnionType({
            types: "invalid" as unknown as typeof Array.prototype,
          }),
        Error,
        "UnionType requires an array of branch types.",
      );
    });

    it("should throw on non-Type branches", () => {
      assertThrows(
        () => new UnionType({ types: ["string" as unknown as Type] }),
        Error,
        "UnionType branches must be Avro types.",
      );
    });

    it("should throw on duplicate branch names", () => {
      const stringType1 = new StringType();
      const stringType2 = new StringType();
      assertThrows(
        () => new UnionType({ types: [stringType1, stringType2] }),
        Error,
        "Duplicate union branch of type name: string",
      );
    });

    it("should throw on type with invalid toJSON", () => {
      const invalidType = new (class extends Type<string> {
        constructor() {
          super();
        }

        public override check() {
          return true;
        }
        public override async writeUnchecked(
          _tap: WritableTapLike,
          _value: string,
        ): Promise<void> {
          await Promise.resolve();
        }
        public override async read(_tap: ReadableTapLike): Promise<string> {
          return await Promise.resolve("");
        }
        public override async skip(_tap: ReadableTapLike): Promise<void> {
          await Promise.resolve();
        }
        public override compare() {
          return 0;
        }
        public override random() {
          return "";
        }
        public override toJSON() {
          return { foo: "bar" };
        } // invalid, no "type" field
        public override async fromBuffer(
          _buffer: ArrayBuffer,
        ): Promise<string> {
          return await Promise.resolve("");
        }
        public override isValid() {
          return true;
        }
        public override cloneFromValue() {
          return "";
        }
        public override createResolver() {
          return null as unknown as Resolver<unknown>;
        }
        public override async match(
          _tap1: ReadableTapLike,
          _tap2: ReadableTapLike,
        ): Promise<number> {
          return await Promise.resolve(0);
        }
        public override fromSyncBuffer(_buffer: ArrayBuffer): string {
          return "";
        }

        public override writeSyncUnchecked(
          _tap: SyncWritableTapLike,
          _value: string,
        ): void {}

        public override readSync(_tap: SyncReadableTapLike): string {
          return "";
        }

        public override skipSync(_tap: SyncReadableTapLike): void {}

        public override matchSync(
          _tap1: SyncReadableTapLike,
          _tap2: SyncReadableTapLike,
        ): number {
          return 0;
        }
      })();
      assertThrows(
        () => new UnionType({ types: [invalidType] }),
        Error,
        "Unable to determine union branch name.",
      );
    });

    it("throws when readSync encounters invalid union index", () => {
      const union = new UnionType({ types: [new StringType()] });
      const buffer = new ArrayBuffer(8);
      const tap = new SyncWritableTap(buffer);
      tap.writeLong(123n);
      const readTap = new SyncReadableTap(buffer);
      assertThrows(
        () => union.readSync(readTap),
        Error,
        "Invalid union index: 123",
      );
    });

    it("UnionFromUnionResolver throws for invalid index via sync tap", () => {
      const union = new UnionType({ types: [new StringType()] });
      const resolver = union.createResolver(union);
      const buffer = new ArrayBuffer(8);
      const tap = new SyncWritableTap(buffer);
      tap.writeLong(999n);
      const readTap = new SyncReadableTap(buffer);
      assertThrows(
        () => resolver.readSync(readTap),
        Error,
        "Invalid union index: 999",
      );
    });

    describe("sync helpers", () => {
      const syncUnion = new UnionType({
        types: [new NullType(), new StringType()],
      });

      it("round-trips via sync buffer", () => {
        const stringValue = { string: "sync" };
        const stringBuffer = syncUnion.toSyncBuffer(stringValue);
        assertEquals(syncUnion.fromSyncBuffer(stringBuffer), stringValue);

        const nullBuffer = syncUnion.toSyncBuffer(null);
        assertEquals(syncUnion.fromSyncBuffer(nullBuffer), null);
      });

      it("reads and writes via sync taps", () => {
        const value = { string: "sync" };
        const buffer = new ArrayBuffer(64);
        const writeTap = new SyncWritableTap(buffer);
        syncUnion.writeSync(writeTap, value);
        const readTap = new SyncReadableTap(buffer);
        assertEquals(syncUnion.readSync(readTap), value);
        assertEquals(readTap.getPos(), writeTap.getPos());
      });

      it("skips values via sync taps", () => {
        const buffer = syncUnion.toSyncBuffer(null);
        const tap = new SyncReadableTap(buffer);
        syncUnion.skipSync(tap);
        assertEquals(tap.getPos(), buffer.byteLength);
      });

      it("skips non-null values via sync taps", () => {
        const buffer = syncUnion.toSyncBuffer({ string: "skip" });
        const tap = new SyncReadableTap(buffer);
        syncUnion.skipSync(tap);
        assertEquals(tap.getPos(), buffer.byteLength);
      });

      it("matches encoded buffers via sync taps", () => {
        const bufNull = syncUnion.toSyncBuffer(null);
        const bufString = syncUnion.toSyncBuffer({ string: "a" });
        assertEquals(
          syncUnion.matchSync(
            new SyncReadableTap(bufNull),
            new SyncReadableTap(bufString),
          ),
          -1,
        );
        assertEquals(
          syncUnion.matchSync(
            new SyncReadableTap(bufString),
            new SyncReadableTap(bufString),
          ),
          0,
        );
        assertEquals(
          syncUnion.matchSync(
            new SyncReadableTap(bufNull),
            new SyncReadableTap(bufNull),
          ),
          0,
        );
      });

      it("matches identical non-null branches via sync taps", () => {
        const bufString = syncUnion.toSyncBuffer({ string: "same" });
        assertEquals(
          syncUnion.matchSync(
            new SyncReadableTap(bufString),
            new SyncReadableTap(bufString),
          ),
          0,
        );
      });

      it("compares different non-null branches via sync taps", () => {
        const multiUnion = new UnionType({
          types: [new IntType(), new StringType()],
        });
        const bufInt = multiUnion.toSyncBuffer({ int: 1 });
        const bufString = multiUnion.toSyncBuffer({ string: "a" });
        // int branch (index 0) < string branch (index 1)
        assertEquals(
          multiUnion.matchSync(
            new SyncReadableTap(bufInt),
            new SyncReadableTap(bufString),
          ),
          -1,
        );
        // string branch (index 1) > int branch (index 0)
        assertEquals(
          multiUnion.matchSync(
            new SyncReadableTap(bufString),
            new SyncReadableTap(bufInt),
          ),
          1,
        );
      });

      it("returns null from sync resolver when branch is null", () => {
        const resolver = syncUnion.createResolver(new NullType());
        assertEquals(
          resolver.readSync(new SyncReadableTap(new ArrayBuffer(0))),
          null,
        );
      });
    });

    describe("validation modes", () => {
      it("write() with validate=false allows invalid values", async () => {
        const noValidateUnion = new UnionType({
          types: [new StringType(), new IntType()],
          validate: false,
        });
        const buffer = new ArrayBuffer(64);
        const tap = new Tap(buffer);
        // This would normally fail validation, but with validate=false it should work
        await noValidateUnion.write(tap, { string: "test" });
        const readTap = new Tap(buffer);
        const result = await noValidateUnion.read(readTap);
        assertEquals(result, { string: "test" });
      });

      it("writeSync() with validate=false allows invalid values", () => {
        const noValidateUnion = new UnionType({
          types: [new StringType(), new IntType()],
          validate: false,
        });
        const buffer = new ArrayBuffer(64);
        const tap = new SyncWritableTap(buffer);
        // This would normally fail validation, but with validate=false it should work
        noValidateUnion.writeSync(tap, { string: "test" });
        const readTap = new SyncReadableTap(buffer);
        const result = noValidateUnion.readSync(readTap);
        assertEquals(result, { string: "test" });
      });

      it("writeUnchecked() works with non-null branch value", async () => {
        const union = new UnionType({
          types: [new StringType(), new IntType()],
        });
        const buffer = new ArrayBuffer(64);
        const tap = new Tap(buffer);
        await union.writeUnchecked(tap, { string: "unchecked" });
        const readTap = new Tap(buffer);
        const result = await union.read(readTap);
        assertEquals(result, { string: "unchecked" });
      });

      it("writeSyncUnchecked() works with non-null branch value", () => {
        const union = new UnionType({
          types: [new StringType(), new IntType()],
        });
        const buffer = new ArrayBuffer(64);
        const tap = new SyncWritableTap(buffer);
        union.writeSyncUnchecked(tap, { int: 42 });
        const readTap = new SyncReadableTap(buffer);
        const result = union.readSync(readTap);
        assertEquals(result, { int: 42 });
      });

      it("writeUnchecked throws for invalid union shapes", async () => {
        const union = new UnionType({
          types: [new StringType(), new IntType()],
        });
        const buffer = new ArrayBuffer(64);

        await assertRejects(
          () => union.writeUnchecked(new Tap(buffer), null),
          ValidationError,
        );
        await assertRejects(
          () =>
            union.writeUnchecked(new Tap(buffer), 123 as unknown as UnionValue),
          ValidationError,
        );
        await assertRejects(
          () =>
            union.writeUnchecked(
              new Tap(buffer),
              { string: "value", int: 1 } as unknown as UnionValue,
            ),
          ValidationError,
        );
        await assertRejects(
          () =>
            union.writeUnchecked(
              new Tap(buffer),
              { other: "value" } as unknown as UnionValue,
            ),
          ValidationError,
        );
        await assertRejects(
          () =>
            union.writeUnchecked(
              new Tap(buffer),
              { string: undefined } as unknown as UnionValue,
            ),
          ValidationError,
        );

        const nullUnion = new UnionType({
          types: [new NullType(), new StringType()],
        });
        await assertRejects(
          () =>
            nullUnion.writeUnchecked(
              new Tap(buffer),
              { null: "value" } as unknown as UnionValue,
            ),
          ValidationError,
        );
        assertThrows(
          () =>
            nullUnion.writeSyncUnchecked(
              new SyncWritableTap(buffer),
              { null: "value" } as unknown as UnionValue,
            ),
          ValidationError,
        );
      });
    });
  });
});

describe("UnionType.schemaJSON", () => {
  const schema = ["null", { type: "fixed", name: "F", size: 1 }];

  it("passes the scope to every branch", () => {
    const type = createType(schema);
    assertInstanceOf(type, UnionType);
    const scope = new SchemaJSONScope();
    (type as UnionType).getTypes()[1].schemaJSON(scope);

    assertEquals(type.schemaJSON(scope), ["null", "F"]);
  });

  it("defines a named branch in the scope", () => {
    const type = createType(schema);
    const scope = new SchemaJSONScope();

    assertEquals(type.schemaJSON(scope), [
      "null",
      { name: "F", type: "fixed", size: 1 },
    ]);
    assertEquals([...scope.defined.keys()], ["F"]);
  });

  it("starts a new scope on each toJSON call", () => {
    const type = createType(schema);
    const expected = ["null", { name: "F", type: "fixed", size: 1 }];
    assertEquals(type.toJSON(), expected);
    assertEquals(type.toJSON(), expected);
  });
});

describe("UnionType defaults", () => {
  const timestamp = { type: "long", logicalType: "timestamp-millis" };

  it("writes the value of a branch without its name", () => {
    assertEquals(createType(["null", "long"]).defaultToJSON(null), null);
    assertEquals(createType(["long", "null"]).defaultToJSON({ long: 5n }), 5);
    assertEquals(
      createType(["null", { type: "map", values: "long" }]).defaultToJSON({
        map: new Map([["k", 1n]]),
      }),
      { k: 1 },
    );
    assertEquals(
      createType([
        "null",
        {
          type: "record",
          name: "In",
          namespace: "a.b",
          fields: [{ name: "n", type: "long" }],
        },
      ]).defaultToJSON({ "a.b.In": { n: 2n } }),
      { n: 2 },
    );
    assertEquals(
      createType(["null", timestamp]).defaultToJSON({ long: new Date(7) }),
      7,
    );
  });

  it("reads a wrapped default by its branch type", () => {
    assertEquals(
      createType(["null", timestamp]).defaultFromJSON({ long: 1000 }),
      { long: new Date(1000) },
    );
  });

  it("leaves a default that matches no branch for cloneFromValue", () => {
    const type = createType(["null", timestamp]);
    assertEquals(type.defaultFromJSON(null), null);
    assertEquals(type.defaultFromJSON("abc"), "abc");
    assertEquals(type.defaultFromJSON({ int: 1 }), { int: 1 });
    assertEquals(type.defaultFromJSON({ a: 1, b: 2 }), { a: 1, b: 2 });
  });
});

describe("UnionType branches whose schema JSON cannot be written", () => {
  const record = {
    type: "record",
    name: "R",
    fields: [{ name: "d", type: "double", default: NaN }],
  };

  it("names array and map branches without writing their children", () => {
    const union = createType([
      "null",
      { type: "array", items: record },
      { type: "map", values: "R" },
    ]) as UnionType;

    assertEquals(
      union.getTypes().map((type) => getBranchTypeName(type)),
      ["null", "array", "map"],
    );
  });
});

describe("UnionType with a logical type on a fixed", () => {
  const decimal = (name: string) =>
    createType({
      type: "fixed",
      name,
      size: 1,
      logicalType: "decimal",
      precision: 2,
    });

  it("names the branch by the full name of the fixed", () => {
    assertEquals(getBranchTypeName(decimal("a.b.Price")), "a.b.Price");
  });

  it("names a logical type on another type by that type", () => {
    const timestamp = createType({
      type: "long",
      logicalType: "timestamp-millis",
    });
    assertEquals(getBranchTypeName(timestamp), "long");
  });

  it("refuses two branches with the same full name", () => {
    assertThrows(
      () => new UnionType({ types: [decimal("a.Price"), decimal("a.Price")] }),
      Error,
      "Duplicate union branch of type name: a.Price",
    );
  });

  it("names a logical type on an enum called map by enum, next to a map", () => {
    class Color extends LogicalType<string, string> {
      constructor(underlying: Type<string>) {
        super(underlying);
      }
      protected override toUnderlying(value: string): string {
        return value;
      }
      protected override fromUnderlying(value: string): string {
        return value;
      }
      protected override isInstance(value: unknown): value is string {
        return typeof value === "string";
      }
      public override toJSON(): JSONType {
        return this.getUnderlyingType().toJSON();
      }
    }
    const color = new Color(
      createType({ type: "enum", name: "map", symbols: ["RED"] }) as Type<
        string
      >,
    );
    const map = createType({ type: "map", values: "int" });
    const union = new UnionType({ types: [map, color] });
    assertEquals(union.fromSyncBuffer(union.toSyncBuffer({ enum: "RED" })), {
      enum: "RED",
    });
  });

  it("accepts the old name for the only such branch", () => {
    const union = new UnionType({ types: [new NullType(), decimal("Price")] });
    assertEquals(union.isValid({ fixed: 5n }), true);
  });

  it("refuses the old name when there are two such branches", () => {
    const union = new UnionType({ types: [decimal("Price"), decimal("Tax")] });
    assertEquals(union.isValid({ fixed: 5n }), false);
  });

  it("refuses the old name when there is no such branch", () => {
    const price = createType({ type: "fixed", name: "Price", size: 1 });
    const union = new UnionType({ types: [new NullType(), price] });
    assertEquals(union.isValid({ fixed: new Uint8Array(1) }), false);
  });

  it("reads a default that is wrapped in the old name", () => {
    const union = new UnionType({ types: [new NullType(), decimal("Price")] });
    assertEquals(union.defaultFromJSON({ fixed: "\u0005" }), { Price: 5n });
  });
});

describe("UnionType.createResolver for a logical type", () => {
  const date = createType({ type: "int", logicalType: "date" });
  const read = (reader: UnionType, writer: Type, value: unknown) =>
    reader.createResolver(writer).readSync(
      new SyncReadableTap(writer.toSyncBuffer(value)),
    );

  it("tries the same logical type before an earlier plain type", () => {
    const reader = new UnionType({ types: [new LongType(), date] });
    assertEquals(read(reader, date, 7), { int: 7 });
  });

  it("uses the first plain type without the same logical type", () => {
    const reader = new UnionType({ types: [new LongType(), new FloatType()] });
    assertEquals(read(reader, date, 7), { long: 7n });
  });

  it("keeps the order for a plain type", () => {
    const reader = new UnionType({ types: [new LongType(), date] });
    assertEquals(read(reader, new IntType(), 7), { long: 7n });
  });

  it("refuses a different logical type", () => {
    const time = createType({ type: "int", logicalType: "time-millis" });
    const reader = new UnionType({ types: [new NullType(), time] });
    assertThrows(
      () => reader.createResolver(date),
      Error,
      "Schema evolution not supported",
    );
  });
});

describe("UnionType.createResolver with a default of NaN", () => {
  const record: SchemaLike = {
    type: "record",
    name: "Reading",
    fields: [{ name: "value", type: "double", default: NaN }],
  };

  it("says that no branch matches, whichever schema has the default", () => {
    for (
      const [writer, reader] of [
        [record, ["null", "int"]],
        ["int", ["null", record]],
      ] as SchemaLike[][]
    ) {
      assertThrows(
        () => createType(reader!).createResolver(createType(writer!)),
        Error,
        "Schema evolution not supported from writer type",
      );
    }
  });
});

describe("UnionType.createResolver with ignoreNamespaces", () => {
  const writer = createType({ type: "fixed", name: "a.Hash", size: 2 });
  const bytes = writer.toSyncBuffer(new Uint8Array([1, 2]));
  const cache = () => new RecordResolverCache({ ignoreNamespaces: true });

  it("refuses a branch in another namespace by default", () => {
    const reader = createType(["null", {
      type: "fixed",
      name: "b.Hash",
      size: 2,
    }]);
    assertThrows(() => reader.createResolver(writer));
  });

  it("picks a branch by its unqualified name", async () => {
    const reader = createType([
      "null",
      { type: "fixed", name: "b.Hash", size: 2 },
    ]);
    const resolver = reader.createResolver(writer, cache());
    const expected = { "b.Hash": new Uint8Array([1, 2]) };
    assertEquals(resolver.readSync(new SyncReadableTap(bytes)), expected);
    assertEquals(await resolver.read(new ReadableTap(bytes)), expected);
  });

  it("refuses branches that then share a name", () => {
    const reader = createType([
      { type: "fixed", name: "b.Hash", size: 2 },
      { type: "fixed", name: "c.Hash", size: 2 },
    ]);
    assertThrows(
      () => reader.createResolver(writer, cache()),
      Error,
      "Cannot tell which type of the union",
    );
  });

  it("passes the option on to a writer's union", () => {
    const writerUnion = createType(["null", {
      type: "fixed",
      name: "a.Hash",
      size: 2,
    }]);
    const reader = createType(["null", {
      type: "fixed",
      name: "b.Hash",
      size: 2,
    }]);
    const resolver = reader.createResolver(writerUnion, cache());
    assertEquals(
      resolver.readSync(
        new SyncReadableTap(
          writerUnion.toSyncBuffer({ "a.Hash": new Uint8Array([1, 2]) }),
        ),
      ),
      { "b.Hash": new Uint8Array([1, 2]) },
    );
  });

  it("reads types of a subclass like those of the class itself", () => {
    class OtherFixed extends FixedType {}
    for (const name of ["a.Hash", "b.Hash"]) {
      const subclassed = new OtherFixed({ ...resolveNames({ name }), size: 2 });
      const plain = createType({ type: "fixed", name, size: 2 });
      const expected = { [name]: new Uint8Array([1, 2]) };
      for (
        const [from, to] of [[
          new OtherFixed({ ...resolveNames({ name: "a.Hash" }), size: 2 }),
          plain,
        ], [writer, subclassed]] as const
      ) {
        const reader = new UnionType({ types: [createType("null"), to] });
        assertEquals(
          reader.createResolver(from, cache()).fromBytes(new Uint8Array(bytes)),
          expected,
        );
      }
    }
  });

  it("refuses several branches even if one has the wrong size", () => {
    const reader = createType([
      { type: "fixed", name: "b.Hash", size: 3 },
      { type: "fixed", name: "c.Hash", size: 2 },
    ]);
    assertThrows(
      () => reader.createResolver(writer, cache()),
      Error,
      "Cannot tell which type of the union",
    );
  });

  describe("when several branches share an unqualified name", () => {
    const user = (name: string, aliases: string[] = []) => ({
      type: "record",
      name,
      aliases,
      fields: [{ name: "id", type: "int" }],
    });
    /** Reads the value with the option on. */
    const read = (writer: SchemaLike, reader: SchemaLike, value: unknown) => {
      const writerType = createType(writer);
      return createType(reader).createResolver(writerType, cache()).readSync(
        new SyncReadableTap(writerType.toSyncBuffer(value)),
      );
    };

    it("prefers the full name, wherever it is", () => {
      const expected = { "a.User": { id: 1 } };
      for (
        const reader of [
          [user("a.User"), user("b.User")],
          [user("b.User"), user("a.User")],
        ]
      ) {
        assertEquals(read(user("a.User"), reader, { id: 1 }), expected);
      }
    });

    it("prefers an alias that is the full name", () => {
      assertEquals(
        read(user("a.User"), [user("b.User"), user("c.Person", ["a.User"])], {
          id: 1,
        }),
        { "c.Person": { id: 1 } },
      );
    });

    it("reads a union with the same schema", () => {
      const union = [user("a.User"), user("b.User")];
      for (const name of ["a.User", "b.User"]) {
        const value = { [name]: { id: 1 } };
        assertEquals(read(union, union, value), value);
      }
    });

    it("does not fall back when the type with the full name does not fit", () => {
      const reader = createType([
        {
          type: "record",
          name: "a.User",
          fields: [{ name: "other", type: "int" }],
        },
        user("b.User"),
      ]);
      assertThrows(
        () => reader.createResolver(createType(user("a.User")), cache()),
        Error,
        "Schema evolution not supported",
      );
    });

    it("does not confuse types of another kind", () => {
      const reader = [
        { type: "fixed", name: "b.User", size: 1 },
        user("c.User"),
      ];
      assertEquals(read(user("a.User"), reader, { id: 1 }), {
        "c.User": { id: 1 },
      });
    });

    it("refuses only the values of an ambiguous type in a writer's union", () => {
      const writer = [user("a.User"), "int"];
      const reader = [user("b.User"), user("c.User"), "long"];
      assertEquals(read(writer, reader, { int: 1 }), { long: 1n });
      assertThrows(() => read(writer, reader, { "a.User": { id: 1 } }));
    });
  });
});

describe("UnionType.createResolver with preferSameType", () => {
  const on = () => new RecordResolverCache({ preferSameType: true });
  /** Reads the value, sync and async, and checks that both give the same. */
  const read = async (
    writer: SchemaLike,
    reader: SchemaLike,
    value: unknown,
    cache?: RecordResolverCache,
  ) => {
    const writerType = createType(writer);
    const resolver = createType(reader).createResolver(writerType, cache);
    const bytes = writerType.toSyncBuffer(value);
    const result = resolver.readSync(new SyncReadableTap(bytes));
    assertEquals(await resolver.read(new ReadableTap(bytes)), result);
    return result;
  };
  const bytes = new TextEncoder().encode("a");

  it("keeps the writer's own type after one it is promoted to", async () => {
    for (
      const [writer, reader, value, first, same] of [
        ["int", ["long", "int"], 1, { long: 1n }, { int: 1 }],
        ["int", ["float", "int"], 1, { float: 1 }, { int: 1 }],
        ["int", ["double", "int"], 1, { double: 1 }, { int: 1 }],
        ["long", ["float", "long"], 1n, { float: 1 }, { long: 1n }],
        ["long", ["double", "long"], 1n, { double: 1 }, { long: 1n }],
        ["float", ["double", "float"], 1, { double: 1 }, { float: 1 }],
        ["string", ["bytes", "string"], "a", { bytes }, { string: "a" }],
        ["bytes", ["string", "bytes"], bytes, { string: "a" }, { bytes }],
      ] as [SchemaLike, SchemaLike, unknown, unknown, unknown][]
    ) {
      // By default, the first that matches, as the specification says.
      assertEquals(await read(writer, reader, value), first);
      assertEquals(
        await read(writer, reader, value, new RecordResolverCache()),
        first,
      );
      assertEquals(await read(writer, reader, value, on()), same);
    }
  });

  it("uses the first promotion if the same type is not there", async () => {
    assertEquals(
      await read("int", ["string", "double", "long"], 1, on()),
      { double: 1 },
    );
  });

  it("does not change data that is read with the same union", async () => {
    const large = { long: 9007199254740993n };
    assertEquals(
      await read(["double", "long"], ["double", "long"], large),
      { double: 9007199254740992 },
    );
    assertEquals(
      await read(["double", "long"], ["double", "long"], large, on()),
      large,
    );
    const invalid = { bytes: new Uint8Array([0xff, 0xfe]) };
    const union = ["string", "bytes"];
    assertEquals(await read(union, union, invalid, on()), invalid);
  });

  it("applies inside records, arrays and maps", async () => {
    const schema = (type: SchemaLike): SchemaLike => ({
      type: "record",
      name: "Row",
      fields: [
        { name: "one", type },
        { name: "list", type: { type: "array", items: type } },
        { name: "map", type: { type: "map", values: type } },
      ],
    });
    assertEquals(
      await read(schema("int"), schema(["float", "int"]), {
        one: 1,
        list: [2],
        map: new Map([["a", 3]]),
      }, on()),
      {
        one: { int: 1 },
        list: [{ int: 2 }],
        map: new Map([["a", { int: 3 }]]),
      },
    );
  });

  it("does not read plain data as a logical type", async () => {
    const uuid: SchemaLike = { type: "string", logicalType: "uuid" };
    assertEquals(
      await read("string", ["bytes", uuid], "a", on()),
      { bytes },
    );
  });

  it("still tries the logical type of the data first", async () => {
    const time: SchemaLike = { type: "int", logicalType: "time-millis" };
    assertEquals(await read(time, ["long", time], 5, on()), { int: 5 });
  });

  it("reads a logical type as its own plain type", async () => {
    const time: SchemaLike = { type: "int", logicalType: "time-millis" };
    assertEquals(await read(time, ["long", "int"], 5), { long: 5n });
    assertEquals(await read(time, ["long", "int"], 5, on()), { int: 5 });
  });

  it("takes a long for a long, whatever its values look like", () => {
    const writer = createType("long");
    const reader = createType(["double", "long"], { longEncoding: "number" });
    assertEquals(
      reader.createResolver(writer, on()).fromBytes(
        new Uint8Array(writer.toSyncBuffer(7n)),
      ),
      { long: 7 },
    );
    const numbers = createType("long", { longEncoding: "number" });
    assertEquals(
      createType(["double", "long"]).createResolver(numbers, on()).fromBytes(
        new Uint8Array(numbers.toSyncBuffer(7)),
      ),
      { long: 7n },
    );
  });

  it("can be used with ignoreNamespaces", async () => {
    const user = (name: string, type: SchemaLike): SchemaLike => ({
      type: "record",
      name,
      fields: [{ name: "id", type }],
    });
    assertEquals(
      await read(
        user("a.User", "int"),
        ["null", user("b.User", ["long", "int"])],
        { id: 1 },
        new RecordResolverCache({
          ignoreNamespaces: true,
          preferSameType: true,
        }),
      ),
      { "b.User": { id: { int: 1 } } },
    );
  });
});
