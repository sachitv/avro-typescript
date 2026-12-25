/**
 * Checks that an array's count, which comes from the data, does not decide how
 * much memory is allocated before its items are read.
 */
import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { SyncReadableTap } from "../../../serialization/tap_sync.ts";
import { createType, type SchemaLike } from "../../../type/create_type.ts";

/** Encodes a non-negative `value` as an Avro long. */
function long(value: number): number[] {
  let raw = BigInt(value) * 2n;
  const out: number[] = [];
  while (raw >= 0x80n) {
    out.push(Number(raw & 0x7fn) | 0x80);
    raw >>= 7n;
  }
  return [...out, Number(raw)];
}

const RECORD = {
  type: "record",
  name: "R",
  fields: [{ name: "a", type: "int" }],
};

// One schema for each way arrays are read.
const ITEMS: [name: string, items: unknown, value: unknown][] = [
  ["int", "int", 7],
  ["bytes", "bytes", Uint8Array.of(7)],
  ["record", RECORD, { a: 7 }],
];

function arrayOf(items: unknown) {
  return createType({ type: "array", items } as SchemaLike);
}

/** Runs `run` and returns the lengths it passed to `new Array(length)`. */
function allocatedLengths(run: () => void): number[] {
  const original = globalThis.Array;
  const lengths: number[] = [];
  globalThis.Array = new Proxy(original, {
    construct(target, args) {
      lengths.push(args[0]);
      return Reflect.construct(target, args);
    },
  });
  try {
    run();
  } finally {
    globalThis.Array = original;
  }
  return lengths;
}

describe("array allocation", () => {
  for (const [name, items, value] of ITEMS) {
    const type = arrayOf(items);
    const item = Array.from(
      new Uint8Array(
        createType(items as SchemaLike)
          .toSyncBuffer(value),
      ),
    );

    it(`reads an empty array of ${name} items`, () => {
      const bytes = Uint8Array.from(long(0));
      const resolver = type.createResolver(arrayOf(items));

      assertEquals(type.readSync(new SyncReadableTap(bytes.buffer)), []);
      assertEquals(type.readSync(new DirectSyncReadableTap(bytes)), []);
      assertEquals(resolver.readSync(new SyncReadableTap(bytes.buffer)), []);
    });

    it(`reads long blocks of ${name} items`, () => {
      const counts = [5000, 1, 9000];
      const bytes = Uint8Array.from([
        ...counts.flatMap((n) => [
          ...long(n),
          ...Array.from({ length: n }, () => item).flat(),
        ]),
        0,
      ]);
      // The counts cross the 4096-slot cap.
      const expected = Array.from(
        { length: counts.reduce((sum, count) => sum + count, 0) },
        () => value,
      );
      const resolver = type.createResolver(arrayOf(items));

      const open = () => new SyncReadableTap(bytes.buffer);
      assertEquals(type.readSync(open()), expected);
      assertEquals(type.readSync(new DirectSyncReadableTap(bytes)), expected);
      assertEquals(resolver.readSync(open()), expected);
    });

    it(`allocates little for a corrupt count of ${name} items`, () => {
      const { buffer } = Uint8Array.from([...long(2 ** 25), ...item]);
      const resolver = type.createResolver(arrayOf(items));
      for (const reader of [type, resolver]) {
        const lengths = allocatedLengths(() => {
          assertThrows(
            () => reader.readSync(new SyncReadableTap(buffer)),
            ReadBufferError,
          );
        });
        assert(lengths.every((length) => length <= 4096), `${lengths}`);
        assert(lengths.includes(4096), `${lengths}`);
      }
    });

    it(`reserves at most 4096 slots in the direct tap for ${name} items`, () => {
      const items = Array.from({ length: 5000 }, () => item).flat();
      const tap = new DirectSyncReadableTap(
        Uint8Array.from([...long(5000), ...items, 0]),
      );
      const lengths = allocatedLengths(() => type.readSync(tap));
      assert(lengths.every((length) => length <= 4096), `${lengths}`);
      assert(lengths.includes(4096), `${lengths}`);
    });

    it(`rejects more ${name} items than an array can hold`, () => {
      const { buffer } = Uint8Array.from([...long(2 ** 32), ...item]);
      assertThrows(
        () => type.readSync(new SyncReadableTap(buffer)),
        RangeError,
        "Invalid array length: 4294967296",
      );
    });
  }

  it("reserves slots in step with the items already read", () => {
    const reserved: number[] = [];
    class RecordingTap extends DirectSyncReadableTap {
      override readIntArrayInto(result: number[], start: number, n: number) {
        reserved.push(result.length - start);
        super.readIntArrayInto(result, start, n);
      }
    }
    // One-byte items that show any repeated or skipped at a run's edge.
    const values = Array.from({ length: 130_005 }, (_, i) => i % 61);
    const block = (start: number, end: number) => [
      ...long(end - start),
      ...values.slice(start, end).flatMap(long),
    ];
    const tap = new RecordingTap(
      Uint8Array.from([
        ...block(0, 30_000),
        ...block(30_000, 30_005),
        ...block(30_005, 130_005),
        0,
        ...long(62),
      ]),
    );

    assertEquals(arrayOf("int").readSync(tap), values);
    assertEquals(tap.readInt(), 62);
    // Three times what came before, or what is left of the block.
    assertEquals(reserved, [4096, 12_288, 13_616, 5, 90_015, 9_985]);
  });

  it("rejects blocks that add up to more than an array can hold", () => {
    const { buffer } = Uint8Array.from([...long(1), 2, ...long(2 ** 32 - 1)]);
    assertThrows(
      () => arrayOf("int").readSync(new SyncReadableTap(buffer)),
      RangeError,
      "Invalid array length: 4294967296",
    );
  });

  it("does not run out of memory on nested corrupt counts", () => {
    // Each level claims 2^25 items; allocating for all of them would need
    // several gigabytes.
    const type = createType({
      type: "record",
      name: "Node",
      fields: [{ name: "children", type: { type: "array", items: "Node" } }],
    });
    const { buffer } = Uint8Array.from(
      Array.from({ length: 200 }, () => long(2 ** 25)).flat(),
    );
    assertThrows(
      () => type.readSync(new SyncReadableTap(buffer)),
      ReadBufferError,
    );
  });
});
