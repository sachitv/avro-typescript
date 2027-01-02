import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SchemaJSONScope } from "../../schema_json_scope.ts";

import { TestTap as Tap } from "../../../serialization/test/test_tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../../serialization/tap_sync.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";
import { ArrayType, readArrayInto } from "../array_type.ts";
import { IntType } from "../../primitive/int_type.ts";
import { LongType } from "../../primitive/long_type.ts";
import { FloatType } from "../../primitive/float_type.ts";
import { DoubleType } from "../../primitive/double_type.ts";
import { BooleanType } from "../../primitive/boolean_type.ts";
import { StringType } from "../../primitive/string_type.ts";
import { BytesType } from "../../primitive/bytes_type.ts";
import type { Type } from "../../type.ts";
import { createType } from "../../../type/create_type.ts";
import {
  CompiledReaderStrategy,
  type CompiledSyncReader,
  InterpretedReaderStrategy,
  type RecordReaderContext,
} from "../record_reader_strategy.ts";
import { createRecord } from "./record_test_utils.ts";

function createArray<T>(items: Type<T>): ArrayType<T> {
  return new ArrayType({ items });
}

function readWithDirectTap<T>(type: ArrayType<T>, values: T[]): T[] {
  const buffer = type.toSyncBuffer(values);
  return type.readSync(new DirectSyncReadableTap(new Uint8Array(buffer)));
}

describe("ArrayType", () => {
  const intItems = new IntType();
  const intArray = createArray(intItems);

  describe("Validation", () => {
    it("validates valid arrays", () => {
      assert(intArray.check([1, 2, 3]));
    });

    it("invalidates non-array values", () => {
      assert(!intArray.check("hello"));
    });

    it("reports element paths in error hook", () => {
      const paths: string[][] = [];
      intArray.check([1, "bad", 3] as unknown[], (path, value, type) => {
        assertEquals(type, intItems);
        assertEquals(value, "bad");
        paths.push(path);
      });
      assertEquals(paths, [["1"]]);
    });

    it("calls error hook when checking non-array value", () => {
      const paths: string[][] = [];
      intArray.check("not an array", (path, value, type) => {
        assertEquals(type, intArray);
        assertEquals(value, "not an array");
        paths.push(path);
      });
      assertEquals(paths, [[]]);
    });

    it("returns false early when element check fails and no error hook", () => {
      assert(!intArray.check([1, "invalid" as unknown]));
    });
  });

  describe("Serialization", () => {
    it("serializes and deserializes using blocks", async () => {
      const buffer = new Uint8Array([1, 2, 2, 0]).buffer;
      const values = await intArray.fromBuffer(buffer);
      assertEquals(values, [1]);
    });

    it("round-trips via toBuffer/fromBuffer", async () => {
      const values = [4, 5, 6];
      const buffer = await intArray.toBuffer(values);
      assertEquals(await intArray.fromBuffer(buffer), values);
    });

    it("round-trips empty array via toBuffer/fromBuffer", async () => {
      const values: number[] = [];
      const buffer = await intArray.toBuffer(values);
      assertEquals(await intArray.fromBuffer(buffer), values);
    });

    it("writes empty array correctly", async () => {
      const buffer = await intArray.toBuffer([]);
      const tap = new Tap(buffer);
      assertEquals(await tap.readLong(), 0n);
    });

    it("round-trips via sync buffer", () => {
      const values = [4, 5, 6];
      const buffer = intArray.toSyncBuffer(values);
      assertEquals(intArray.fromSyncBuffer(buffer), values);
    });

    it("handles empty arrays via sync buffer", () => {
      const buffer = intArray.toSyncBuffer([]);
      assertEquals(intArray.fromSyncBuffer(buffer), []);
    });

    it("writes arrays correctly via write method", async () => {
      const buffer = new ArrayBuffer(20);
      const writeTap = new Tap(buffer);
      await intArray.write(writeTap, [10, 20]);

      const readTap = new Tap(buffer);
      const result = await intArray.read(readTap);
      assertEquals(result, [10, 20]);
    });

    it("reads and writes via sync taps", () => {
      const buffer = new ArrayBuffer(64);
      const writeTap = new SyncWritableTap(buffer);
      intArray.writeSync(writeTap, [10, 20]);
      const readTap = new SyncReadableTap(buffer);
      assertEquals(readTap.getPos(), 0);
      assertEquals(intArray.readSync(readTap), [10, 20]);
      assertEquals(readTap.getPos(), writeTap.getPos());
    });

    it("reads primitive arrays through the direct sync bulk path", () => {
      assertEquals(readWithDirectTap(intArray, [1, -2, 3]), [1, -2, 3]);
      assertEquals(
        readWithDirectTap(createArray(new LongType()), [1n, -2n, 3n]),
        [1n, -2n, 3n],
      );
      assertEquals(
        readWithDirectTap(createArray(new FloatType()), [1.5, -2.25]),
        [1.5, -2.25],
      );
      assertEquals(
        readWithDirectTap(createArray(new DoubleType()), [1.25, -2.5]),
        [1.25, -2.5],
      );
      assertEquals(
        readWithDirectTap(createArray(new BooleanType()), [true, false, true]),
        [true, false, true],
      );
      assertEquals(
        readWithDirectTap(createArray(new StringType()), ["alpha", "beta"]),
        ["alpha", "beta"],
      );
    });

    it("reads size-prefixed primitive blocks through the direct sync bulk path", () => {
      const buffer = new ArrayBuffer(64);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeInt(-2);
      writeTap.writeLong(2n);
      writeTap.writeInt(10);
      writeTap.writeInt(20);
      writeTap.writeInt(0);
      const encoded = buffer.slice(0, writeTap.getPos());

      assertEquals(
        intArray.readSync(new DirectSyncReadableTap(new Uint8Array(encoded))),
        [10, 20],
      );
    });

    it("reads later size-prefixed primitive blocks through the direct sync bulk path", () => {
      const buffer = new ArrayBuffer(64);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeInt(1);
      writeTap.writeInt(10);
      writeTap.writeInt(-2);
      writeTap.writeLong(2n);
      writeTap.writeInt(20);
      writeTap.writeInt(30);
      writeTap.writeInt(0);
      const encoded = buffer.slice(0, writeTap.getPos());

      assertEquals(
        intArray.readSync(new DirectSyncReadableTap(new Uint8Array(encoded))),
        [10, 20, 30],
      );
    });

    it("falls back from direct sync reads for non-primitive arrays", () => {
      const bytesArray = createArray(new BytesType());
      const buffer = new ArrayBuffer(64);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeInt(-1);
      writeTap.writeLong(3n);
      writeTap.writeBytes(new Uint8Array([1, 2]));
      writeTap.writeInt(0);
      const encoded = buffer.slice(0, writeTap.getPos());

      const [value] = bytesArray.readSync(
        new DirectSyncReadableTap(new Uint8Array(encoded)),
      );
      assert(value);
      assertEquals([...value], [1, 2]);
    });
  });

  describe("Skipping", () => {
    it("skips encoded array blocks", async () => {
      const buffer = await intArray.toBuffer([7, 8]);
      const tap = new Tap(buffer);
      await intArray.skip(tap);
      assertEquals(tap.getPos(), buffer.byteLength);
    });

    it("skips encoded array blocks via sync taps", () => {
      const buffer = intArray.toSyncBuffer([7, 8]);
      const tap = new SyncReadableTap(buffer);
      intArray.skipSync(tap);
      assertEquals(tap.getPos(), buffer.byteLength);
    });

    it("skips size-prefixed blocks via sync taps", async () => {
      const tempBuffer = new ArrayBuffer(16);
      const tempTap = new Tap(tempBuffer);
      await tempTap.writeLong(100n);
      await tempTap.writeLong(200n);
      const blockSize = tempTap.getPos();

      const buffer = new ArrayBuffer(32);
      const writeTap = new Tap(buffer);
      await writeTap.writeLong(-2n);
      await writeTap.writeLong(BigInt(blockSize));
      await writeTap.writeLong(100n);
      await writeTap.writeLong(200n);
      await writeTap.writeLong(0n);

      const encoded = buffer.slice(0, writeTap.getPos());
      const tap = new SyncReadableTap(encoded);
      intArray.skipSync(tap);
      assertEquals(tap.getPos(), encoded.byteLength);
    });

    it("skips size-prefixed array blocks", async () => {
      // Calculate block size
      const tempBuffer = new ArrayBuffer(10);
      const tempTap = new Tap(tempBuffer);
      await tempTap.writeLong(100n);
      await tempTap.writeLong(200n);
      const blockSize = tempTap.getPos();

      // Create a buffer with negative count (size-prefixed)
      const buffer = new ArrayBuffer(7); // -2n(1) + blockSize(1) + block(4) + 0n(1)
      const writeTap = new Tap(buffer);
      await writeTap.writeLong(-2n); // negative count
      await writeTap.writeLong(BigInt(blockSize)); // block size
      await writeTap.writeLong(100n);
      await writeTap.writeLong(200n);
      await writeTap.writeLong(0n); // terminator

      const readTap = new Tap(buffer);
      await intArray.skip(readTap);
      assertEquals(readTap.getPos(), buffer.byteLength);
    });
  });

  describe("Matching", () => {
    it("matches encoded arrays via sync taps", () => {
      const buf1 = intArray.toSyncBuffer([1, 2]);
      const buf2 = intArray.toSyncBuffer([1, 3]);
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(buf1),
          new SyncReadableTap(buf2),
        ),
        -1,
      );
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(buf2),
          new SyncReadableTap(buf1),
        ),
        1,
      );
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(buf1),
          new SyncReadableTap(intArray.toSyncBuffer([1, 2])),
        ),
        0,
      );
    });

    it("handles size-prefixed blocks inside matchSync loop", async () => {
      const items = [123, 456];

      const elementBuffer = await intItems.toBuffer(items[1]);
      const elementSize = elementBuffer.byteLength;

      const multiBlockBuf = new ArrayBuffer(30);
      const tap = new Tap(multiBlockBuf);

      await tap.writeLong(1n);
      await intItems.write(tap, items[0]);
      await tap.writeLong(-1n);
      await tap.writeLong(BigInt(elementSize));
      await intItems.write(tap, items[1]);
      await tap.writeLong(0n);

      const buf1 = multiBlockBuf.slice(0, tap.getPos());
      const buf2 = intArray.toSyncBuffer(items);

      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(buf1),
          new SyncReadableTap(buf2),
        ),
        0,
      );
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(buf2),
          new SyncReadableTap(buf1),
        ),
        0,
      );
    });

    it("returns 0 when matching empty arrays via sync taps", () => {
      const emptyBuffer = intArray.toSyncBuffer([]);
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(emptyBuffer),
          new SyncReadableTap(emptyBuffer),
        ),
        0,
      );
    });

    it("tests matchSync conditions where n1 < n2 and n1 > n2", () => {
      // Test case where first array is shorter (n1 < n2)
      const shortArray = [1, 2];
      const longArray = [1, 2, 3, 4];

      const bufShort = intArray.toSyncBuffer(shortArray);
      const bufLong = intArray.toSyncBuffer(longArray);

      // When comparing short vs long, should return -1 (n1 < n2)
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(bufShort),
          new SyncReadableTap(bufLong),
        ),
        -1,
      );

      // When comparing long vs short, should return 1 (n1 > n2)
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(bufLong),
          new SyncReadableTap(bufShort),
        ),
        1,
      );

      // Test with empty array vs non-empty array
      const emptyBuffer = intArray.toSyncBuffer([]);
      const nonEmptyBuffer = intArray.toSyncBuffer([1, 2, 3]);

      // Empty vs non-empty should return -1 (n1 < n2)
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(emptyBuffer),
          new SyncReadableTap(nonEmptyBuffer),
        ),
        -1,
      );

      // Non-empty vs empty should return 1 (n1 > n2)
      assertEquals(
        intArray.matchSync(
          new SyncReadableTap(nonEmptyBuffer),
          new SyncReadableTap(emptyBuffer),
        ),
        1,
      );
    });

    it("should match encoded array buffers", async () => {
      const arr1 = [1, 2];
      const arr2 = [1, 3];
      const arr3 = [1, 2, 4];

      const buf1 = await intArray.toBuffer(arr1);
      const buf2 = await intArray.toBuffer(arr2);
      const buf3 = await intArray.toBuffer(arr3);

      assertEquals(await intArray.match(new Tap(buf1), new Tap(buf2)), -1); // [1,2] < [1,3]
      assertEquals(await intArray.match(new Tap(buf2), new Tap(buf1)), 1); // [1,3] > [1,2]
      assertEquals(await intArray.match(new Tap(buf1), new Tap(buf3)), -1); // [1,2] < [1,2,4] (shorter first)
      assertEquals(await intArray.match(new Tap(buf3), new Tap(buf1)), 1); // [1,2,4] > [1,2]
      const buf1_copy = await intArray.toBuffer(arr1);
      assertEquals(await intArray.match(new Tap(buf1), new Tap(buf1_copy)), 0); // equal

      // Test size-prefixed block (negative count)
      const sizePrefixedBuf = new ArrayBuffer(20);
      const tap = new Tap(sizePrefixedBuf);
      await tap.writeLong(-2n); // negative count for size-prefixed
      await tap.writeLong(3n); // byte size of the block (1 byte for int 1 + 2 bytes for int 32)
      await tap.writeLong(1n);
      await tap.writeLong(32n); // int 32 requires 2 bytes in zigzag varint encoding
      await tap.writeLong(0n); // terminator

      const normalBuf = await intArray.toBuffer([1, 32]);
      assertEquals(
        await intArray.match(new Tap(sizePrefixedBuf), new Tap(normalBuf)),
        0,
      ); // should be equal
    });

    it("handles size-prefixed blocks inside match loop", async () => {
      const items = [123, 456];

      // Calculate size of the second element to build a size-prefixed block
      const elementBuffer = await intItems.toBuffer(items[1]);
      const elementSize = elementBuffer.byteLength;

      const multiBlockBuf = new ArrayBuffer(30);
      const tap = new Tap(multiBlockBuf);

      // First block: standard, one element
      await tap.writeLong(1n);
      await intItems.write(tap, items[0]);

      // Second block: size-prefixed, one element
      await tap.writeLong(-1n);
      await tap.writeLong(BigInt(elementSize));
      await intItems.write(tap, items[1]);

      // Terminator
      await tap.writeLong(0n);

      const buf1 = multiBlockBuf.slice(0, tap.getPos());
      const buf2 = await intArray.toBuffer(items);

      // This forces match() to call #readArraySize on a size-prefixed block
      // from inside its loop.
      assertEquals(await intArray.match(new Tap(buf1), new Tap(buf2)), 0);
      assertEquals(await intArray.match(new Tap(buf2), new Tap(buf1)), 0);
    });
  });

  describe("Error Handling", () => {
    it("throws when writeSync receives a non-array", () => {
      const buffer = new ArrayBuffer(16);
      const tap = new SyncWritableTap(buffer);
      assertThrows(
        () => intArray.writeSync(tap, "invalid" as unknown as number[]),
        Error,
        "Invalid value",
      );
    });

    it("throws error in write when value is not array", async () => {
      const buffer = new ArrayBuffer(10);
      const tap = new Tap(buffer);
      await assertRejects(
        () => intArray.write(tap, "not an array" as unknown as number[]),
        Error,
        "Invalid value",
      );
    });

    it("throws when toSyncBuffer receives invalid value", () => {
      assertThrows(
        () => intArray.toSyncBuffer("invalid" as unknown as number[]),
        Error,
      );
    });

    it("serializes with toSyncBuffer when validation is disabled", () => {
      const arrayNoValidate = new ArrayType({
        items: intItems,
        validate: false,
      });
      const values = [4, 5];
      const buffer = arrayNoValidate.toSyncBuffer(values);
      assertEquals(arrayNoValidate.fromSyncBuffer(buffer), values);
    });

    it("throws error in toBuffer when value is not array", async () => {
      await assertRejects(
        () => intArray.toBuffer("not an array" as unknown as number[]),
        Error,
        "Invalid value",
      );
    });

    it("throws error in clone when value is not array", () => {
      assertThrows(
        () => intArray.cloneFromValue("not an array" as unknown as number[]),
        Error,
        "Cannot clone non-array value.",
      );
    });

    it("throws error when constructor receives falsy items", () => {
      assertThrows(
        () =>
          new ArrayType({
            items: undefined as unknown as Type<unknown>,
          }),
        Error,
        "ArrayType requires an items type.",
      );
    });

    it("throws resolver error for incompatible writer arrays", () => {
      const stringArray = createArray(new StringType());
      const intArrayReader = createArray(new IntType());
      assertThrows(() => intArrayReader.createResolver(stringArray));
    });

    it("falls back to super createResolver for non-array writer types", () => {
      const stringType = new StringType();
      assertThrows(
        () => intArray.createResolver(stringType),
        Error,
        "Schema evolution not supported",
      );
    });
  });

  describe("Resolver", () => {
    it("creates resolver for compatible writer arrays", async () => {
      // Writer schema: array of strings
      const stringArray = createArray(new StringType());
      // Reader schema: array of byte arrays (compatible evolution)
      const bytesArray = createArray(new BytesType());
      // Create resolver to adapt from string array to byte array
      const resolver = bytesArray.createResolver(stringArray);
      // Write an array of 2 strings containing binary data
      const buffer = await stringArray.toBuffer(["\x01\x02", "\x03\x04"]);
      const tap = new Tap(buffer);
      // Read using resolver: strings evolve to Uint8Arrays
      const result = await resolver.read(tap) as Uint8Array[];
      // Result should be an array of 2 Uint8Arrays
      assertEquals(result.length, 2);
      assertEquals([...result[0]], [1, 2]); // First string "\x01\x02" -> bytes [1, 2]
      assertEquals([...result[1]], [3, 4]); // Second string "\x03\x04" -> bytes [3, 4]
    });

    it("reads size-prefixed trailing blocks through the sync resolver", () => {
      const intArrayWriter = createArray(new IntType());
      const longArrayReader = createArray(new LongType());
      const resolver = longArrayReader.createResolver(intArrayWriter);
      const buffer = new ArrayBuffer(64);
      const w = new SyncWritableTap(buffer);
      w.writeInt(1);
      w.writeInt(5);
      // Second block uses a negative (size-prefixed) count.
      w.writeInt(-2);
      w.writeLong(2n);
      w.writeInt(6);
      w.writeInt(7);
      w.writeInt(0);
      const tap = new SyncReadableTap(buffer);
      assertEquals(resolver.readSync(tap), [5n, 6n, 7n]);
    });

    it("reads initial size-prefixed blocks through the sync resolver", () => {
      const intArrayWriter = createArray(new IntType());
      const longArrayReader = createArray(new LongType());
      const resolver = longArrayReader.createResolver(intArrayWriter);
      const buffer = new ArrayBuffer(64);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeInt(-2);
      writeTap.writeLong(2n);
      writeTap.writeInt(5);
      writeTap.writeInt(6);
      writeTap.writeInt(0);
      const tap = new SyncReadableTap(buffer);

      assertEquals(resolver.readSync(tap), [5n, 6n]);
    });

    it("reads resolver values synchronously", () => {
      const stringArray = createArray(new StringType());
      const bytesArray = createArray(new BytesType());
      const resolver = bytesArray.createResolver(stringArray);
      const buffer = stringArray.toSyncBuffer(["\x01\x02"]);
      const result = resolver.readSync(
        new SyncReadableTap(buffer),
      ) as Uint8Array[];
      assertEquals(result.length, 1);
      assertEquals([...result[0]], [1, 2]);
    });

    it("resolves array of array of ints to array of array of longs", async () => {
      // Writer schema: array of array of ints
      const intArray = createArray(new IntType());
      const writerSchema = createArray(intArray);

      // Reader schema: array of array of longs
      const longArray = createArray(new LongType());
      const readerSchema = createArray(longArray);

      // Create resolver
      const resolver = readerSchema.createResolver(writerSchema);

      // Test data: nested arrays of ints
      const testData = [
        [1, 2],
        [3, 4, 5],
      ];

      // Write with writer schema
      const buffer = await writerSchema.toBuffer(testData);
      const tap = new Tap(buffer);

      // Read with resolver (evolves ints to longs)
      const result = await resolver.read(tap) as bigint[][];

      // Expected: arrays of bigints
      const expected = [
        [1n, 2n],
        [3n, 4n, 5n],
      ];
      assertEquals(result, expected);
    });
  });

  describe("Cloning", () => {
    it("clones arrays deeply", () => {
      const original = [9, 10];
      const cloned = intArray.cloneFromValue(original);
      assertEquals(cloned, original);
      cloned[0] = 99;
      assertEquals(original[0], 9);
    });
  });

  describe("Comparison", () => {
    it("compares arrays lexicographically", () => {
      assertEquals(intArray.compare([], []), 0);
      assertEquals(intArray.compare([], [1]), -1);
      assertEquals(intArray.compare([1, 2], [1, 3]), -1);
      assertEquals(intArray.compare([2], [1, 3]), 1);
    });

    it("compares arrays by length when elements are equal", () => {
      assertEquals(intArray.compare([1, 2], [1, 2, 3]), -1);
      assertEquals(intArray.compare([1, 2, 3], [1, 2]), 1);
    });
  });

  describe("Random Generation", () => {
    it("generates random arrays", () => {
      const randomValue = intArray.random();
      assert(Array.isArray(randomValue));
    });
  });

  describe("JSON Serialization", () => {
    it("serializes to JSON correctly", () => {
      assertEquals(intArray.toJSON(), {
        type: "array",
        items: intItems.toJSON(),
      });
    });

    it("exposes items type", () => {
      assertEquals(intArray.getItemsType(), intItems);
    });
  });

  describe("Nested Arrays", () => {
    it("handles nested arrays of ints", async () => {
      // Create array of array of ints
      const intArrayOfInts = createArray(intArray);

      // Test data: array of arrays
      const nestedData = [
        [1, 2],
        [3, 4, 5],
        [6],
      ];

      // Round-trip via toBuffer/fromBuffer
      const buffer = await intArrayOfInts.toBuffer(nestedData);
      const result = await intArrayOfInts.fromBuffer(buffer);
      assertEquals(result, nestedData);

      // Test validation
      assert(intArrayOfInts.check(nestedData));
      assert(!intArrayOfInts.check("not an array"));
      assert(!intArrayOfInts.check([1, 2])); // inner elements must be arrays

      // Test cloning
      const cloned = intArrayOfInts.cloneFromValue(nestedData);
      assertEquals(cloned, nestedData);
      cloned[0][0] = 99;
      assertEquals(nestedData[0][0], 1); // deep clone
    });
  });

  describe("compiled record block reading", () => {
    it("round-trips records and reuses the cached block reader", () => {
      const recordArray = createType({
        type: "array",
        items: {
          type: "record",
          name: "CachedArrayItem",
          fields: [
            { name: "id", type: "int" },
            { name: "name", type: "string" },
          ],
        },
      }) as ArrayType<Record<string, unknown>>;
      const values = [
        { id: 1, name: "one" },
        { id: 2, name: "two" },
      ];
      const buffer = recordArray.toSyncBuffer(values);

      assertEquals(recordArray.fromSyncBuffer(buffer), values);
      assertEquals(recordArray.fromSyncBuffer(buffer), values);
      assertEquals(
        recordArray.fromSyncBuffer(recordArray.toSyncBuffer([])),
        [],
      );
    });

    it("reads mixed positive and size-prefixed record blocks", () => {
      const itemType = createRecord({
        name: "MixedBlockItem",
        fields: [
          { name: "id", type: new IntType() },
          { name: "name", type: new StringType() },
        ],
      });
      const recordArray = createArray(itemType);
      const values = [
        { id: 1, name: "one" },
        { id: 2, name: "two" },
      ];
      const secondRecord = itemType.toSyncBuffer(values[1]);
      const buffer = new ArrayBuffer(128);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeInt(1);
      itemType.writeSync(writeTap, values[0]);
      writeTap.writeInt(-1);
      writeTap.writeLong(BigInt(secondRecord.byteLength));
      writeTap.writeFixed(new Uint8Array(secondRecord));
      writeTap.writeInt(0);
      const encoded = buffer.slice(0, writeTap.getPos());

      assertEquals(
        recordArray.readSync(
          new DirectSyncReadableTap(new Uint8Array(encoded)),
        ),
        values,
      );
    });

    it("reads size-prefixed blocks after the first block via the generic path", () => {
      const arr = createArray(new IntType());
      const buffer = new ArrayBuffer(64);
      const w = new SyncWritableTap(buffer);
      w.writeInt(2);
      w.writeInt(1);
      w.writeInt(2);
      // Second block uses a negative (size-prefixed) count.
      w.writeInt(-2);
      w.writeLong(2n);
      w.writeInt(3);
      w.writeInt(4);
      w.writeInt(0);
      // SyncReadableTap has no bulk methods, so this takes the generic loop.
      const tap = new SyncReadableTap(buffer);
      assertEquals(arr.readSync(tap), [1, 2, 3, 4]);
    });

    it("reads size-prefixed and trailing blocks through the record block reader", () => {
      const recordArray = createType({
        type: "array",
        items: {
          type: "record",
          name: "BlockLayoutRecord",
          fields: [{ name: "id", type: "int" }],
        },
      }) as ArrayType<Record<string, unknown>>;
      const buffer = new ArrayBuffer(64);
      const w = new SyncWritableTap(buffer);
      // First block is size-prefixed (negative count), then a plain block.
      w.writeInt(-2);
      w.writeLong(2n);
      w.writeInt(7);
      w.writeInt(8);
      w.writeInt(1);
      w.writeInt(9);
      w.writeInt(0);
      const tap = new DirectSyncReadableTap(
        new Uint8Array(buffer, 0, w.getPos()),
      );
      assertEquals(recordArray.readSync(tap), [
        { id: 7 },
        { id: 8 },
        { id: 9 },
      ]);
    });

    it("falls back to the scalar reader for records wider than ten fields", () => {
      const fieldNames = Array.from({ length: 12 }, (_, i) => `field${i}`);
      const recordArray = createType({
        type: "array",
        items: {
          type: "record",
          name: "WideArrayItem",
          fields: fieldNames.map((name) => ({
            name,
            type: "int",
          })),
        },
      }) as ArrayType<Record<string, unknown>>;
      const values = [0, 100].map((base) =>
        Object.fromEntries(fieldNames.map((name, i) => [name, base + i]))
      );

      assertEquals(
        recordArray.fromSyncBuffer(recordArray.toSyncBuffer(values)),
        values,
      );
    });

    it("preserves custom scalar reader strategy semantics", () => {
      class TaggedReaderStrategy extends CompiledReaderStrategy {
        public override assembleSyncRecordReader(
          context: RecordReaderContext,
          fieldReaders: CompiledSyncReader[],
        ): CompiledSyncReader {
          const readRecord = super.assembleSyncRecordReader(
            context,
            fieldReaders,
          );
          return (tap) => ({
            ...(readRecord(tap) as Record<string, unknown>),
            tagged: true,
          });
        }
      }

      const itemType = createRecord({
        name: "TaggedArrayItem",
        fields: [{ name: "id", type: new IntType() }],
        readerStrategy: new TaggedReaderStrategy(),
      });
      const recordArray = createArray(itemType);
      const buffer = recordArray.toSyncBuffer([{ id: 1 }, { id: 2 }]);

      assertEquals(recordArray.fromSyncBuffer(buffer), [
        { id: 1, tagged: true },
        { id: 2, tagged: true },
      ]);
    });

    it("uses the scalar fallback for interpreted reader strategies", () => {
      const itemType = createRecord({
        name: "InterpretedArrayItem",
        fields: [
          { name: "id", type: new IntType() },
          { name: "name", type: new StringType() },
        ],
        readerStrategy: new InterpretedReaderStrategy(),
      });
      const recordArray = createArray(itemType);
      const values = [
        { id: 1, name: "one" },
        { id: 2, name: "two" },
      ];

      assertEquals(
        recordArray.fromSyncBuffer(recordArray.toSyncBuffer(values)),
        values,
      );
    });

    it("supports recursive arrays of records", () => {
      const nodeArray = createType({
        type: "array",
        items: {
          type: "record",
          name: "ArrayTreeNode",
          fields: [
            { name: "value", type: "int" },
            {
              name: "children",
              type: { type: "array", items: "ArrayTreeNode" },
            },
          ],
        },
      }) as ArrayType<Record<string, unknown>>;
      const values = [
        {
          value: 1,
          children: [
            { value: 2, children: [] },
            {
              value: 3,
              children: [{ value: 4, children: [] }],
            },
          ],
        },
      ];

      assertEquals(
        nodeArray.fromSyncBuffer(nodeArray.toSyncBuffer(values)),
        values,
      );
    });

    it("preserves __proto__ in wide async and sync record fallbacks", async () => {
      const itemType = createRecord({
        name: "PrototypeFieldArrayItem",
        fields: [
          ...Array.from({ length: 10 }, (_, index) => ({
            name: `f${index}`,
            type: new IntType(),
          })),
          { name: "__proto__", type: new StringType() },
        ],
      });
      const recordArray = createArray(itemType);
      const value: Record<string, unknown> = Object.fromEntries(
        Array.from({ length: 10 }, (_, index) => [`f${index}`, index]),
      );
      Object.defineProperty(value, "__proto__", {
        configurable: true,
        enumerable: true,
        value: "safe",
        writable: true,
      });

      const [asyncDecoded] = await recordArray.fromBuffer(
        await recordArray.toBuffer([value]),
      );
      assert(Object.hasOwn(asyncDecoded, "__proto__"));
      assertEquals(asyncDecoded["__proto__"], "safe");
      assertEquals(Object.getPrototypeOf(asyncDecoded), Object.prototype);

      const [syncDecoded] = recordArray.fromSyncBuffer(
        recordArray.toSyncBuffer([value]),
      );
      assert(Object.hasOwn(syncDecoded, "__proto__"));
      assertEquals(syncDecoded["__proto__"], "safe");
      assertEquals(Object.getPrototypeOf(syncDecoded), Object.prototype);
    });
  });
});

describe("readArrayInto", () => {
  it("reads positive block count", async () => {
    const buffer = new ArrayBuffer(20);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(2n); // block count
    await writeTap.writeLong(10n); // element 1
    await writeTap.writeLong(20n); // element 2
    await writeTap.writeLong(0n); // terminator

    const readTap = new Tap(buffer);
    const results: bigint[] = [];
    await readArrayInto(
      readTap,
      (t) => t.readLong(),
      (value) => results.push(value),
    );
    assertEquals(results, [10n, 20n]);
  });

  it("reads negative block count (size-prefixed)", async () => {
    const buffer = new ArrayBuffer(30);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(-2n); // negative block count
    await writeTap.writeLong(100n); // block size, ignored
    await writeTap.writeLong(30n);
    await writeTap.writeLong(40n);
    await writeTap.writeLong(0n);

    const readTap = new Tap(buffer);
    const results: bigint[] = [];
    await readArrayInto(
      readTap,
      (t) => t.readLong(),
      (value) => results.push(value),
    );
    assertEquals(results, [30n, 40n]);
  });

  it("stops at terminator", async () => {
    const buffer = new ArrayBuffer(25);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(1n);
    await writeTap.writeLong(50n);
    await writeTap.writeLong(0n); // terminator
    await writeTap.writeLong(1n); // more, but should stop
    await writeTap.writeLong(60n);

    const readTap = new Tap(buffer);
    const results: bigint[] = [];
    await readArrayInto(
      readTap,
      (t) => t.readLong(),
      (value) => results.push(value),
    );
    assertEquals(results, [50n]);
  });

  it("throws on bigint outside safe integer range", async () => {
    const buffer = new ArrayBuffer(15);
    const writeTap = new Tap(buffer);
    // Write a large bigint > MAX_SAFE_INTEGER
    const largeBigInt = BigInt(Number.MAX_SAFE_INTEGER) + 1n;
    await writeTap.writeLong(largeBigInt);

    const readTap = new Tap(buffer);
    await assertRejects(
      async () => {
        await readArrayInto(
          readTap,
          (t) => t.readLong(),
          () => {},
        );
      },
      RangeError,
      "Array block length value 9007199254740992 is outside the safe integer range.",
    );
  });
});

describe("ArrayType generic sync block reads", () => {
  // Bytes items take neither the primitive bulk path nor the record block
  // path, so these cover the general element-at-a-time block loop.
  const bytesArray = new ArrayType({ items: new BytesType() });

  it("reads a positive block count", async () => {
    const buffer = new ArrayBuffer(20);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(2n);
    await writeTap.writeBytes(new Uint8Array([1, 2]));
    await writeTap.writeBytes(new Uint8Array([3]));
    await writeTap.writeLong(0n);

    const encoded = buffer.slice(0, writeTap.getPos());
    const result = bytesArray.readSync(new SyncReadableTap(encoded));

    assertEquals(result.map((bytes) => Array.from(bytes)), [[1, 2], [3]]);
  });

  it("reads a negative (size-prefixed) block count", async () => {
    const buffer = new ArrayBuffer(30);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(-2n);
    await writeTap.writeLong(100n);
    await writeTap.writeBytes(new Uint8Array([30]));
    await writeTap.writeBytes(new Uint8Array([40]));
    await writeTap.writeLong(0n);

    const encoded = buffer.slice(0, writeTap.getPos());
    const result = bytesArray.readSync(new SyncReadableTap(encoded));

    assertEquals(result.map((bytes) => Array.from(bytes)), [[30], [40]]);
  });

  it("reads multiple blocks and grows the result across them", async () => {
    const buffer = new ArrayBuffer(40);
    const writeTap = new Tap(buffer);
    await writeTap.writeLong(1n);
    await writeTap.writeBytes(new Uint8Array([7]));
    await writeTap.writeLong(2n);
    await writeTap.writeBytes(new Uint8Array([8]));
    await writeTap.writeBytes(new Uint8Array([9]));
    await writeTap.writeLong(0n);

    const encoded = buffer.slice(0, writeTap.getPos());
    const result = bytesArray.readSync(new SyncReadableTap(encoded));

    assertEquals(result.map((bytes) => Array.from(bytes)), [[7], [8], [9]]);
  });
});

describe("ArrayType large array writeLong fallback", () => {
  const intItems = new IntType();
  const intArray = new ArrayType({ items: intItems, validate: false });

  it("uses writeLong for array length > 0x7FFFFFFF in writeUnchecked (async)", async () => {
    // Create a mock array-like object with a huge length but no actual elements
    const hugeLength = 0x80000000; // 2^31, just over the threshold
    const mockArray = {
      length: hugeLength,
      [Symbol.iterator]: function* () {
        // Yield nothing - we just need to test the writeLong branch
      },
    } as unknown as number[];

    // Track which write methods are called
    const calls: Array<{ method: string; value: number | bigint }> = [];
    const mockTap = {
      // deno-lint-ignore require-await
      writeInt: async (value: number) => {
        calls.push({ method: "writeInt", value });
      },
      // deno-lint-ignore require-await
      writeLong: async (value: bigint) => {
        calls.push({ method: "writeLong", value });
      },
    };

    await intArray.writeUnchecked(
      mockTap as unknown as Parameters<typeof intArray.writeUnchecked>[0],
      mockArray,
    );

    // Should have called writeLong for the block count (huge length)
    // and writeInt for the terminal 0
    assertEquals(calls.length, 2);
    assertEquals(calls[0].method, "writeLong");
    assertEquals(calls[0].value, BigInt(hugeLength));
    assertEquals(calls[1].method, "writeInt");
    assertEquals(calls[1].value, 0);
  });

  it("uses writeLong for array length > 0x7FFFFFFF in writeSyncUnchecked", () => {
    // Create a mock array-like object with a huge length but no actual elements
    const hugeLength = 0x80000000; // 2^31, just over the threshold
    const mockArray = {
      length: hugeLength,
      [Symbol.iterator]: function* () {
        // Yield nothing - we just need to test the writeLong branch
      },
    } as unknown as number[];

    // Track which write methods are called
    const calls: Array<{ method: string; value: number | bigint }> = [];
    const mockTap = {
      writeInt: (value: number) => {
        calls.push({ method: "writeInt", value });
      },
      writeLong: (value: bigint) => {
        calls.push({ method: "writeLong", value });
      },
    };

    intArray.writeSyncUnchecked(
      mockTap as unknown as Parameters<typeof intArray.writeSyncUnchecked>[0],
      mockArray,
    );

    // Should have called writeLong for the block count (huge length)
    // and writeInt for the terminal 0
    assertEquals(calls.length, 2);
    assertEquals(calls[0].method, "writeLong");
    assertEquals(calls[0].value, BigInt(hugeLength));
    assertEquals(calls[1].method, "writeInt");
    assertEquals(calls[1].value, 0);
  });
});

describe("ArrayType recursive schemas", () => {
  // Regression: classifying the items type by expanding it to JSON recursed
  // forever whenever the recursion reached the array through anything other
  // than a bare record reference, so the first readSync blew the stack.
  const recursiveShapes: Array<{ name: string; items: unknown }> = [
    { name: "array of nullable self-reference", items: ["null", "Node"] },
    { name: "array of record self-reference", items: "Node" },
    {
      name: "array of map of self-reference",
      items: { type: "map", values: "Node" },
    },
    {
      name: "array of array of self-reference",
      items: { type: "array", items: "Node" },
    },
  ];

  for (const { name, items } of recursiveShapes) {
    it(`round-trips a ${name} synchronously`, () => {
      const type = createType({
        type: "record",
        name: "Node",
        fields: [
          { name: "label", type: "string" },
          { name: "children", type: { type: "array", items } },
        ],
      } as never);

      const value = { label: "root", children: [] };
      const buffer = type.toSyncBuffer(value as never);
      assertEquals(type.fromSyncBuffer(buffer), value);
    });
  }

  // Damaged data can have a level in each byte, and every call of a level takes
  // stack. How many levels fit depends on what V8 has optimised by then, so this
  // counts the calls: the record, its field, the array and its items. Generated
  // code does the first two in one.
  it("needs at most four calls for each level of a recursive array", () => {
    const type = createType({
      type: "record",
      name: "Node",
      fields: [{ name: "children", type: { type: "array", items: "Node" } }],
    });
    const levels = 100;
    // Each byte is an array of one node, and the last one has no end.
    const data = new Uint8Array(levels).fill(2);
    const limit = Error.stackTraceLimit;
    Error.stackTraceLimit = Infinity;
    try {
      const error = assertThrows(
        () => type.fromSyncBuffer(data.buffer),
        ReadBufferError,
      );
      const calls = error.stack!.split("\n    at ")
        .filter((call) => !call.includes("/test/"));
      assert(calls.length > levels);
      // A few more are for the start and the end.
      assert(
        calls.length < 4 * levels + 50,
        `${calls.length} calls for ${levels} levels`,
      );
    } finally {
      Error.stackTraceLimit = limit;
    }
  });

  it("reads a populated recursive tree synchronously", () => {
    const type = createType({
      type: "record",
      name: "Node",
      fields: [
        { name: "label", type: "string" },
        {
          name: "children",
          type: { type: "array", items: ["null", "Node"] },
        },
      ],
    } as never);

    const value = {
      label: "root",
      children: [null, { Node: { label: "leaf", children: [] } }],
    };
    const buffer = type.toSyncBuffer(value as never);
    assertEquals(type.fromSyncBuffer(buffer), value);
  });
});

describe("ArrayType items classification", () => {
  it("does not take the bulk path for a logical type over a primitive", () => {
    // Logical types wrap their underlying type rather than extending it, so
    // they must keep their own read path. Taking the bulk long path here would
    // yield raw bigints instead of the logical Date values.
    const type = createType({
      type: "array",
      items: { type: "long", logicalType: "timestamp-millis" },
    } as never);

    const value = [new Date(Date.UTC(2020, 0, 2, 3, 4, 5))];
    const buffer = type.toSyncBuffer(value as never);
    const decoded = type.fromSyncBuffer(buffer) as Date[];
    assertEquals(decoded.length, 1);
    assert(decoded[0] instanceof Date);
    assertEquals(decoded[0].getTime(), value[0]!.getTime());
  });

  it("reads a fixed-size items array without the bulk path", () => {
    const type = createType({
      type: "array",
      items: { type: "fixed", name: "F3", size: 3 },
    } as never);

    const value = [new Uint8Array([1, 2, 3])];
    const buffer = type.toSyncBuffer(value as never);
    const decoded = type.fromSyncBuffer(buffer) as Uint8Array[];
    assertEquals(Array.from(decoded[0]!), [1, 2, 3]);
  });
});

describe("ArrayType sync block counts beyond the int32 fast path", () => {
  // Avro block counts are longs. A count whose varint is wider than an int32
  // allows (here a padded six-byte encoding) is valid Avro that the async path
  // accepts, so every sync read path must decode it as a long too rather than
  // rejecting it with readInt's int32 RangeError.
  const paddedCount = (count: number, trailing: number[] = []) => [
    (count << 1) | 0x80,
    0x80,
    0x80,
    0x80,
    0x80,
    0x00,
    ...trailing,
  ];

  const syncTaps = [
    {
      name: "SyncReadableTap",
      open: (bytes: number[]) =>
        new SyncReadableTap(new Uint8Array(bytes).buffer),
    },
    {
      name: "DirectSyncReadableTap",
      open: (bytes: number[]) =>
        new DirectSyncReadableTap(new Uint8Array(bytes)),
    },
  ];

  for (const { name, open } of syncTaps) {
    it(`reads primitive arrays via ${name}`, async () => {
      const intArray = createArray(new IntType());
      const bytes = [...paddedCount(2), 2, 4, 0];

      assertEquals(intArray.readSync(open(bytes)), [1, 2]);
      assertEquals(
        await intArray.read(new Tap(new Uint8Array(bytes).buffer)),
        [1, 2],
      );
    });

    it(`reads string arrays with wide element lengths via ${name}`, () => {
      // Element lengths are longs too, so the bulk string path must accept a
      // padded length the per-element readString path accepts.
      const stringArray = createArray(new StringType());
      const bytes = [...paddedCount(1), ...paddedCount(1, [0x78]), 0];

      assertEquals(stringArray.readSync(open(bytes)), ["x"]);
    });

    it(`reads generic arrays via ${name}`, () => {
      const bytesArray = createArray(new BytesType());
      const bytes = [...paddedCount(1), 4, 7, 8, ...paddedCount(1), 0, 0];

      const result = bytesArray.readSync(open(bytes));
      assertEquals(result.map((value) => Array.from(value)), [[7, 8], []]);
    });

    it(`reads record arrays via ${name}`, () => {
      const recordArray = createArray(createRecord({
        name: "WideCountItem",
        fields: [{ name: "id", type: new IntType() }],
      }));
      // A padded count of -1 (zig-zag 1) announces a size-prefixed block, so
      // the one-byte block size precedes the record's single int field.
      const bytes = [0x81, 0x80, 0x80, 0x80, 0x80, 0x00, 2, 6, 0];

      assertEquals(recordArray.readSync(open(bytes)), [{ id: 3 }]);
    });

    it(`rejects a count beyond the safe integer range via ${name}`, () => {
      // readLength's long fallback names the block in the error, matching the
      // message the async reader raises for the same bytes.
      const buffer = new ArrayBuffer(16);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeLong(BigInt(Number.MAX_SAFE_INTEGER) + 1n);
      const bytes = Array.from(new Uint8Array(buffer, 0, writeTap.getPos()));

      assertThrows(
        () => createArray(new IntType()).readSync(open(bytes)),
        RangeError,
        "Array block length value 9007199254740992 is outside the safe integer range.",
      );
    });

    it(`reports a negative oversized count like the async reader via ${name}`, async () => {
      // The signed count is range-checked before it is negated, so sync and
      // async name the same (negative) value for a corrupt size-prefixed count.
      const buffer = new ArrayBuffer(16);
      const writeTap = new SyncWritableTap(buffer);
      writeTap.writeLong(-(BigInt(Number.MAX_SAFE_INTEGER) + 1n));
      const bytes = Array.from(new Uint8Array(buffer, 0, writeTap.getPos()));
      const expected =
        "Array block length value -9007199254740992 is outside the safe integer range.";

      assertThrows(
        () => createArray(new IntType()).readSync(open(bytes)),
        RangeError,
        expected,
      );
      await assertRejects(
        () =>
          createArray(new IntType()).read(
            new Tap(new Uint8Array(bytes).buffer),
          ),
        RangeError,
        expected,
      );
    });

    it(`reads resolved arrays via ${name}`, () => {
      const resolver = createArray(new LongType()).createResolver(
        createArray(new IntType()),
      );
      const bytes = [...paddedCount(2), 2, 4, 0];

      assertEquals(resolver.readSync(open(bytes)), [1n, 2n]);
    });
  }
});

describe("ArrayType.schemaJSON", () => {
  const schema = {
    type: "array",
    items: { type: "fixed", name: "F", size: 1 },
  } as const;

  it("passes the scope to the items type", () => {
    const type = createType(schema);
    assertInstanceOf(type, ArrayType);
    const scope = new SchemaJSONScope();
    (type as ArrayType).getItemsType().schemaJSON(scope);

    assertEquals(type.schemaJSON(scope), { type: "array", items: "F" });
  });

  it("defines a named items type in the scope", () => {
    const type = createType(schema);
    const scope = new SchemaJSONScope();

    assertEquals(type.schemaJSON(scope), {
      type: "array",
      items: { name: "F", type: "fixed", size: 1 },
    });
    assertEquals([...scope.defined.keys()], ["F"]);
  });

  it("starts a new scope on each toJSON call", () => {
    const type = createType(schema);
    const expected = {
      type: "array",
      items: { name: "F", type: "fixed", size: 1 },
    };
    assertEquals(type.toJSON(), expected);
    assertEquals(type.toJSON(), expected);
  });
});

describe("ArrayType defaults", () => {
  const timestamp = { type: "long", logicalType: "timestamp-millis" };

  it("writes each item by its type", () => {
    assertEquals(
      createType({ type: "array", items: "long" }).defaultToJSON([1n, -2n]),
      [1, -2],
    );
    assertEquals(
      createType({ type: "array", items: "bytes" }).defaultToJSON([
        Uint8Array.of(0, 255),
      ]),
      ["\u0000\u00ff"],
    );
    assertEquals(
      createType({ type: "array", items: "int" }).defaultToJSON([]),
      [],
    );
  });

  it("reads each item by its type", () => {
    const type = createType({ type: "array", items: timestamp });
    assertEquals(type.defaultFromJSON([1000, new Date(2000)]), [
      new Date(1000),
      new Date(2000),
    ]);
  });

  it("leaves a default that is not an array for cloneFromValue", () => {
    assertEquals(
      createType({ type: "array", items: "int" }).defaultFromJSON("x"),
      "x",
    );
  });
});
