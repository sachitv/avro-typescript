import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ArrayType, readArrayInto } from "../array_type.ts";
import { NullType } from "../../primitive/null_type.ts";
import { IntType } from "../../primitive/int_type.ts";
import { DoubleType } from "../../primitive/double_type.ts";
import { LogicalType } from "../../logical/logical_type.ts";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../../serialization/tap_sync.ts";
import { TestTap } from "../../../serialization/test/test_tap.ts";
import { createType, type SchemaLike } from "../../../type/create_type.ts";

type Claim = [count: number, emptyValues: number | undefined];

class RecordingTap extends ReadableTap {
  claims: Claim[] = [];
  override claimItems(count: number, emptyValues?: number): void {
    this.claims.push([count, emptyValues]);
    super.claimItems(count, emptyValues);
  }
}

class RecordingSyncTap extends SyncReadableTap {
  claims: Claim[] = [];
  override claimItems(count: number, emptyValues?: number): void {
    this.claims.push([count, emptyValues]);
    super.claimItems(count, emptyValues);
  }
}

/** A logical null with its own skip, so its size is not fixed. */
class OwnSkipNull extends LogicalType<null, null> {
  asyncSkips = 0;
  syncSkips = 0;

  constructor() {
    super(new NullType());
  }
  protected override isInstance(value: unknown): value is null {
    return value === null;
  }
  public override toJSON() {
    return "null";
  }
  protected override toUnderlying(value: null): null {
    return value;
  }
  protected override fromUnderlying(value: null): null {
    return value;
  }
  public override skip(): Promise<void> {
    this.asyncSkips++;
    return Promise.resolve();
  }
  public override skipSync(): void {
    this.syncSkips++;
  }
}

const NULL_ARRAY = new ArrayType({ items: new NullType() });
const INT_ARRAY = new ArrayType({ items: new IntType() });
const DOUBLE_ARRAY = new ArrayType({ items: new DoubleType() });

/** Encodes a block header, optional size-prefixed items, and the terminator. */
function encodeArray(
  count: number,
  items?: Uint8Array,
  blockSize?: number,
): ArrayBuffer {
  const buffer = new ArrayBuffer(64 + (items?.length ?? 0));
  const tap = new SyncWritableTap(buffer);
  tap.writeLong(BigInt(count));
  if (blockSize !== undefined) {
    tap.writeLong(BigInt(blockSize));
  }
  if (items) {
    tap.writeFixed(items);
  }
  tap.writeLong(0n);
  return buffer.slice(0, tap.getPos());
}

describe("readArrayInto", () => {
  it("claims each block with the values per item", async () => {
    for (const sizePrefixed of [false, true]) {
      const data = sizePrefixed
        ? encodeArray(-2, undefined, 0)
        : encodeArray(2);
      const defaultTap = new RecordingTap(data);
      const defaultItems: null[] = [];
      await readArrayInto(
        defaultTap,
        () => Promise.resolve(null),
        (value) => defaultItems.push(value),
      );
      assertEquals(defaultItems, [null, null]);
      assertEquals(defaultTap.claims, [[2, 0]]);

      const twoTap = new RecordingTap(data);
      await readArrayInto(
        twoTap,
        () => Promise.resolve(null),
        () => {},
        2,
      );
      assertEquals(twoTap.claims, [[2, 2]]);
    }
  });

  it("works with a tap that has no claimItems", async () => {
    const tap = new TestTap(encodeArray(2));
    const items: null[] = [];
    await readArrayInto(
      tap,
      () => Promise.resolve(null),
      (value) => items.push(value),
    );
    assertEquals(items, [null, null]);
  });
});

describe("ArrayType reading claims", () => {
  it("claims each block with the values per item when reading async", async () => {
    for (const sizePrefixed of [false, true]) {
      const nullData = sizePrefixed
        ? encodeArray(-2, undefined, 0)
        : NULL_ARRAY.toSyncBuffer([null, null]);
      const nullTap = new RecordingTap(nullData);
      assertEquals(await NULL_ARRAY.read(nullTap), [null, null]);
      assertEquals(nullTap.claims, [[2, 1]]);
      assertEquals(nullTap.getPos(), nullData.byteLength);

      const intData = sizePrefixed
        ? encodeArray(-2, Uint8Array.of(14, 16), 2)
        : INT_ARRAY.toSyncBuffer([7, 8]);
      const intTap = new RecordingTap(intData);
      assertEquals(await INT_ARRAY.read(intTap), [7, 8]);
      assertEquals(intTap.claims, [[2, 0]]);
      assertEquals(intTap.getPos(), intData.byteLength);
    }
  });

  it("claims each block with the values per item when reading sync", () => {
    for (const sizePrefixed of [false, true]) {
      const nullData = sizePrefixed
        ? encodeArray(-2, undefined, 0)
        : NULL_ARRAY.toSyncBuffer([null, null]);
      const nullTap = new RecordingSyncTap(nullData);
      assertEquals(NULL_ARRAY.readSync(nullTap), [null, null]);
      assertEquals(nullTap.claims, [[2, 1]]);
      assertEquals(nullTap.getPos(), nullData.byteLength);

      const intData = sizePrefixed
        ? encodeArray(-2, Uint8Array.of(14, 16), 2)
        : INT_ARRAY.toSyncBuffer([7, 8]);
      const intTap = new RecordingSyncTap(intData);
      assertEquals(INT_ARRAY.readSync(intTap), [7, 8]);
      assertEquals(intTap.claims, [[2, 0]]);
      assertEquals(intTap.getPos(), intData.byteLength);
    }
  });
});

describe("ArrayType skip claims", () => {
  const customType = new OwnSkipNull();
  const CUSTOM_ARRAY = new ArrayType({ items: customType });

  const fixed = [
    [DOUBLE_ARRAY, DOUBLE_ARRAY.toSyncBuffer([1.5, 2.5])],
    [NULL_ARRAY, NULL_ARRAY.toSyncBuffer([null, null])],
  ] as const;

  it("claims a fixed-size block once when skipping async", async () => {
    for (const [type, data] of fixed) {
      const tap = new RecordingTap(data);
      await type.skip(tap);
      assertEquals(tap.claims, [[2, undefined]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims a fixed-size block once when skipping sync", () => {
    for (const [type, data] of fixed) {
      const tap = new RecordingSyncTap(data);
      type.skipSync(tap);
      assertEquals(tap.claims, [[2, undefined]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims variable-size items with their values when skipping async", async () => {
    const intData = INT_ARRAY.toSyncBuffer([7, 8]);
    const intTap = new RecordingTap(intData);
    await INT_ARRAY.skip(intTap);
    assertEquals(intTap.claims, [[2, 0]]);
    assertEquals(intTap.getPos(), intData.byteLength);

    const customData = encodeArray(2);
    const customTap = new RecordingTap(customData);
    await CUSTOM_ARRAY.skip(customTap);
    assertEquals(customTap.claims, [[2, 1]]);
    assertEquals(customType.asyncSkips, 2);
    assertEquals(customTap.getPos(), customData.byteLength);
  });

  it("claims variable-size items with their values when skipping sync", () => {
    const intData = INT_ARRAY.toSyncBuffer([7, 8]);
    const intTap = new RecordingSyncTap(intData);
    INT_ARRAY.skipSync(intTap);
    assertEquals(intTap.claims, [[2, 0]]);
    assertEquals(intTap.getPos(), intData.byteLength);

    const customData = encodeArray(2);
    const customTap = new RecordingSyncTap(customData);
    CUSTOM_ARRAY.skipSync(customTap);
    assertEquals(customTap.claims, [[2, 1]]);
    assertEquals(customType.syncSkips, 2);
    assertEquals(customTap.getPos(), customData.byteLength);
  });

  it("claims a size-prefixed block without empty values", async () => {
    const data = encodeArray(-2, Uint8Array.of(14, 16), 2);
    const asyncTap = new RecordingTap(data);
    await INT_ARRAY.skip(asyncTap);
    assertEquals(asyncTap.claims, [[2, undefined]]);
    assertEquals(asyncTap.getPos(), data.byteLength);

    const syncTap = new RecordingSyncTap(data);
    INT_ARRAY.skipSync(syncTap);
    assertEquals(syncTap.claims, [[2, undefined]]);
    assertEquals(syncTap.getPos(), data.byteLength);
  });
});

describe("ArrayType.match claims", () => {
  it("claims each block with the values per item when comparing async", async () => {
    for (const sizePrefixed of [false, true]) {
      const data = sizePrefixed
        ? encodeArray(-2, undefined, 0)
        : NULL_ARRAY.toSyncBuffer([null, null]);
      const tap1 = new RecordingTap(data);
      const tap2 = new RecordingTap(data);
      assertEquals(await NULL_ARRAY.match(tap1, tap2), 0);
      assertEquals(tap1.claims, [[2, 1], [0, 1]]);
      assertEquals(tap2.claims, [[2, 1], [0, 1]]);
      assertEquals(tap1.getPos(), data.byteLength);
      assertEquals(tap2.getPos(), data.byteLength);
    }
  });

  it("claims each block with the values per item when comparing sync", () => {
    for (const sizePrefixed of [false, true]) {
      const data = sizePrefixed
        ? encodeArray(-2, undefined, 0)
        : NULL_ARRAY.toSyncBuffer([null, null]);
      const tap1 = new RecordingSyncTap(data);
      const tap2 = new RecordingSyncTap(data);
      assertEquals(NULL_ARRAY.matchSync(tap1, tap2), 0);
      assertEquals(tap1.claims, [[2, 1], [0, 1]]);
      assertEquals(tap2.claims, [[2, 1], [0, 1]]);
      assertEquals(tap1.getPos(), data.byteLength);
      assertEquals(tap2.getPos(), data.byteLength);
    }
  });
});

describe("ArrayType resolver claims", () => {
  const EMPTY = { type: "record", name: "Row", fields: [] } as const;
  const ADDING_ARRAY = {
    type: "record",
    name: "Row",
    fields: [{
      name: "added",
      type: { type: "array", items: "null" },
      default: [null, null],
    }],
  } as const;
  const writer = createType({
    type: "array",
    items: EMPTY,
  } as SchemaLike);
  const reader = createType({
    type: "array",
    items: ADDING_ARRAY,
  } as SchemaLike);
  const resolver = reader.createResolver(writer);
  const expected = [
    { added: [null, null] },
    { added: [null, null] },
    { added: [null, null] },
  ];

  it("claims the values that resolved items make when reading async", async () => {
    for (const sizePrefixed of [false, true]) {
      const data = sizePrefixed
        ? encodeArray(-3, undefined, 0)
        : writer.toSyncBuffer([{}, {}, {}]);
      const tap = new RecordingTap(data);
      assertEquals(await resolver.read(tap), expected);
      assertEquals(tap.claims, [[3, 4]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims the values that resolved items make when reading sync", () => {
    for (const sizePrefixed of [false, true]) {
      const data = sizePrefixed
        ? encodeArray(-3, undefined, 0)
        : writer.toSyncBuffer([{}, {}, {}]);
      const tap = new RecordingSyncTap(data);
      assertEquals(resolver.readSync(tap), expected);
      assertEquals(tap.claims, [[3, 4]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("refuses a count over the limit for resolved items", async () => {
    const data = encodeArray(2_500_001);
    const message =
      "The data has more than 10000000 values in array items that take no bytes, which is the most that one tap reads.";
    await assertRejects(
      () => resolver.read(new ReadableTap(data)),
      RangeError,
      message,
    );
    assertThrows(
      () => resolver.readSync(new SyncReadableTap(data)),
      RangeError,
      message,
    );
  });
});

// The reader has none of the fields, so each item is only skipped. These taps
// can skip past the end of the data, so the items do not notice that it ended.
describe("ArrayType with items that a resolver skips", () => {
  const arrayOf = (fields: unknown[]) =>
    createType({
      type: "array",
      items: { type: "record", name: "Item", fields },
    } as SchemaLike);
  const writer = arrayOf([{ name: "value", type: "double" }]);
  const resolver = arrayOf([]).createResolver(writer);

  // How many items the data has, and how many are read before the end is
  // noticed: 4,096, and then at most three times those before.
  for (const [items, read] of [[3, 4096], [5000, 4096 * 4], [20_000, 65_536]]) {
    it(`stops soon after the end of data with ${items} items`, async () => {
      // Few enough to fail instead of hang if it reads all of them.
      const count = 200_000;
      // Without the count after the block.
      const data = encodeArray(count, new Uint8Array(items * 8)).slice(0, -1);
      const start = encodeArray(count).byteLength - 1;
      const tap = new ReadableTap(data);
      const error = await assertRejects(
        () => resolver.read(tap),
        ReadBufferError,
      );
      const syncTap = new SyncReadableTap(data);
      const syncError = assertThrows(
        () => resolver.readSync(syncTap),
        ReadBufferError,
      );
      assertEquals(syncError.message, error.message);
      assertEquals(error.offset, start + read * 8);
    });
  }

  it("reads all items of a long block", async () => {
    const values = Array.from({ length: 10_000 }, (_, value) => ({ value }));
    const data = writer.toSyncBuffer(values);
    const expected = values.map(() => ({}));
    const tap = new ReadableTap(data);
    assertEquals(await resolver.read(tap), expected);
    assertEquals(tap.getPos(), data.byteLength);
    const syncTap = new SyncReadableTap(data);
    assertEquals(resolver.readSync(syncTap), expected);
    assertEquals(syncTap.getPos(), data.byteLength);
  });
});

describe("ArrayType.match with items that are ignored", () => {
  const type = createType({
    type: "array",
    items: {
      type: "record",
      name: "Item",
      fields: [{ name: "value", type: "double", order: "ignore" }],
    },
  });
  const arrayOf = (length: number) =>
    type.toSyncBuffer(Array.from({ length }, (_, value) => ({ value })));
  const damaged = encodeArray(200_000, new Uint8Array(3 * 8));
  const long = arrayOf(10_000);

  for (
    const [name, data1, data2] of [
      ["first", damaged, long],
      ["second", long, damaged],
    ] as const
  ) {
    it(`stops soon after the end of the ${name} array`, async () => {
      const error = await assertRejects(
        () => type.match(new ReadableTap(data1), new ReadableTap(data2)),
        ReadBufferError,
      );
      const syncError = assertThrows(
        () =>
          type.matchSync(
            new SyncReadableTap(data1),
            new SyncReadableTap(data2),
          ),
        ReadBufferError,
      );
      assertEquals(syncError.message, error.message);
      const start = encodeArray(200_000).byteLength - 1;
      assertEquals(error.offset, start + 4096 * 8);
    });
  }

  it("compares long arrays completely", async () => {
    const shorter = arrayOf(9_999);
    for (const [other, expected] of [[long, 0], [shorter, 1]] as const) {
      assertEquals(
        await type.match(new ReadableTap(long), new ReadableTap(other)),
        expected,
      );
      assertEquals(
        type.matchSync(new SyncReadableTap(long), new SyncReadableTap(other)),
        expected,
      );
    }
  });
});
