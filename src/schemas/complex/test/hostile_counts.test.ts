import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";
import { varint } from "../../../serialization/container/test/container_fixtures.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { SyncReadableTap } from "../../../serialization/tap_sync.ts";
import { TestTap } from "../../../serialization/test/test_tap.ts";
import { createType, type SchemaLike } from "../../../type/create_type.ts";

/**
 * Blocks with a count that the data does not have the items for. The tests only
 * end if the count is refused, or takes no time: a loop over it runs for years.
 */
const HUGE = 2 ** 52;
const MILLION = 1_000_000;

const ROW = {
  type: "record",
  name: "Row",
  fields: [{ name: "a", type: "double" }, { name: "b", type: "boolean" }],
};
const EMPTY = { type: "record", name: "Empty", fields: [] };
const array = (items: unknown) => ({ type: "array", items }) as SchemaLike;
const map = (values: unknown) => ({ type: "map", values }) as SchemaLike;
/** Skips `value` and has `after`. */
const skipping = (value: unknown) =>
  ({
    writer: {
      type: "record",
      name: "R",
      fields: [{ name: "value", type: value }, { name: "after", type: "int" }],
    },
    reader: {
      type: "record",
      name: "R",
      fields: [{ name: "after", type: "int" }],
    },
  }) as { writer: SchemaLike; reader: SchemaLike };

/** The bytes of some longs, which counts and ints are as well. */
const longs = (...values: number[]): ArrayBuffer =>
  Uint8Array.from(values.flatMap(varint)).buffer;

type Action = "read" | "skip" | "match";

/** Runs an action on the async tap, and on both sync taps. */
async function runAll(
  action: Action,
  schema: SchemaLike,
  data: ArrayBuffer,
): Promise<PromiseSettledResult<unknown>[]> {
  const type = createType(schema);
  const runs = [
    () =>
      action === "match"
        ? type.match(new ReadableTap(data), new ReadableTap(data))
        : type[action](new ReadableTap(data)),
    ...[
      () => new SyncReadableTap(data),
      () => new DirectSyncReadableTap(new Uint8Array(data)),
    ].map((makeTap) => () =>
      action === "match"
        ? type.matchSync(makeTap(), makeTap())
        : type[`${action}Sync`](makeTap())
    ),
  ];
  return await Promise.allSettled(runs.map(async (run) => await run()));
}

async function assertAllRefuse(
  action: Action,
  schema: SchemaLike,
  data: ArrayBuffer,
  error: typeof RangeError | typeof ReadBufferError,
): Promise<void> {
  for (const result of await runAll(action, schema, data)) {
    const reason = result.status === "rejected" ? result.reason : result;
    assertEquals(
      reason.constructor,
      error,
      `${action} ${JSON.stringify(schema)}: ${Deno.inspect(reason)}`,
    );
  }
}

describe("a huge count of array items", () => {
  const TAKE_NO_BYTES = ["null", EMPTY, {
    ...EMPTY,
    fields: [{ name: "n", type: "null" }],
  }];
  const TAKE_BYTES = [
    "boolean",
    "float",
    "double",
    "int",
    "string",
    ROW,
    ["null"],
    {
      type: "fixed",
      name: "F",
      size: 3,
    },
    array("null"),
  ];

  it("is refused when it is read or compared", async () => {
    for (const action of ["read", "match"] as const) {
      for (const items of TAKE_NO_BYTES) {
        await assertAllRefuse(action, array(items), longs(HUGE, 0), RangeError);
        await assertAllRefuse(
          action,
          array(items),
          longs(-HUGE, 0, 0),
          RangeError,
        );
      }
    }
    for (const items of TAKE_BYTES) {
      await assertAllRefuse(
        "match",
        array(items),
        longs(HUGE, 0, 0),
        ReadBufferError,
      );
    }
  });

  it("is refused when the items take bytes and are skipped", async () => {
    for (const items of [...TAKE_BYTES, map("null")]) {
      await assertAllRefuse(
        "skip",
        array(items),
        longs(HUGE, 0, 0),
        ReadBufferError,
      );
    }
  });

  it("takes no time when the items take no bytes and are skipped", async () => {
    for (const items of TAKE_NO_BYTES) {
      for (const data of [longs(HUGE, 0), longs(-HUGE, 0, 0)]) {
        const results = await runAll("skip", array(items), data);
        assertEquals(results.map(({ status }) => status), [
          "fulfilled",
          "fulfilled",
          "fulfilled",
        ]);
      }
    }
  });

  it("is refused in a field that the reader does not have", async () => {
    for (const items of TAKE_BYTES) {
      const { reader, writer } = skipping(array(items));
      const resolver = createType(reader).createResolver(createType(writer));
      const data = longs(HUGE, 0, 0);
      await assertRejects(
        () => resolver.read(new ReadableTap(data)),
        ReadBufferError,
      );
      assertThrows(
        () => resolver.readSync(new SyncReadableTap(data)),
        ReadBufferError,
      );
    }
  });

  it("is refused when it is read into another type", async () => {
    const reader = createType(array({
      ...EMPTY,
      fields: [{ name: "a", type: "int", default: 1 }],
    }));
    const resolver = reader.createResolver(createType(array(EMPTY)));
    const data = longs(HUGE, 0);
    await assertRejects(
      () => resolver.read(new ReadableTap(data)),
      RangeError,
    );
    assertThrows(
      () => resolver.readSync(new SyncReadableTap(data)),
      RangeError,
    );
  });
});

describe("a huge count of map entries", () => {
  it("is refused, as each key takes a byte", async () => {
    for (const values of ["null", EMPTY, "boolean", array("null")]) {
      for (const action of ["read", "skip"] as const) {
        await assertAllRefuse(
          action,
          map(values),
          longs(HUGE, 0, 0),
          ReadBufferError,
        );
      }
    }
  });
});

describe("skipped array items", () => {
  it("end where the next value starts", async () => {
    for (
      const [items, value] of [
        ["null", null],
        ["boolean", true],
        ["float", 1],
        ["double", 2],
        [ROW, { a: 1, b: true }],
        ["string", "text"],
      ]
    ) {
      const { reader, writer } = skipping(array(items));
      const type = createType(writer);
      const resolver = createType(reader).createResolver(type);
      for (const count of [0, 1, 300]) {
        const data = await type.toBuffer({
          value: new Array(count).fill(value),
          after: 42,
        });
        const expected = { after: 42 };
        assertEquals(await resolver.read(new ReadableTap(data)), expected);
        assertEquals(resolver.readSync(new SyncReadableTap(data)), expected);
        assertEquals(
          resolver.readSync(new DirectSyncReadableTap(new Uint8Array(data))),
          expected,
        );
      }
    }
  });
});

describe("the limit of values that take no bytes", () => {
  const type = createType(array("null"));

  it("is 10 million for one tap", async () => {
    // Blocks count together, and so do several arrays.
    for (
      const counts of [[10 * MILLION, 1, 0], [6 * MILLION, 0, 5 * MILLION, 0]]
    ) {
      const data = longs(...counts);
      const tap = new SyncReadableTap(data);
      const asyncTap = new ReadableTap(data);
      const arrays = counts.filter((count) => count === 0).length;
      const readAll = async (read: () => unknown) => {
        for (let i = 0; i < arrays; i++) {
          await read();
        }
      };
      await assertRejects(
        () => readAll(() => type.match(asyncTap, new ReadableTap(data))),
        RangeError,
        "more than 10000000 values",
      );
      await assertRejects(
        () => readAll(() => type.readSync(tap)),
        RangeError,
        "more than 10000000 values",
      );
    }
  });

  it("permits 10 million", () => {
    const tap = new SyncReadableTap(longs(10 * MILLION, 0));
    assertEquals((type.readSync(tap) as null[]).length, 10 * MILLION);
  });

  it("is not there for a tap without claimItems", async () => {
    // As taps from before it existed.
    const tap = new TestTap(new ArrayBuffer(16));
    await tap.writeLong(3n);
    await tap.writeLong(0n);
    tap._testOnlyResetPos();
    assertEquals(await type.read(tap), [null, null, null]);
    tap._testOnlyResetPos();
    await type.skip(tap);
    assertEquals(tap.getPos(), 2);
  });
});
