import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../create_type.ts";
import type { Type } from "../../schemas/type.ts";
import type { DurationValue } from "../../schemas/logical/duration_logical_type.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { SyncReadableTap } from "../../serialization/tap_sync.ts";

/*
 * The Avro specification, on the sort order: "bytes and fixed data are compared
 * lexicographically by unsigned 8-bit values." And on logical types: "A logical
 * type is always serialized using its underlying Avro type so that values are
 * encoded in exactly the same way as the equivalent Avro type that does not
 * have a logicalType attribute."
 *
 * So durations compare by their 12 bytes. The numbers are little-endian, so
 * this is not an order by length of time.
 */
const DURATION = {
  type: "fixed",
  name: "Term",
  size: 12,
  logicalType: "duration",
} as const;

// The first byte of 1 month is 1, and the first byte of 256 months is 0.
const ONE: DurationValue = { months: 1, days: 0, millis: 0 };
const MANY: DurationValue = { months: 256, days: 0, millis: 0 };

function createRecord(order: string): Type {
  return createType({
    type: "record",
    name: "R",
    fields: [{ name: "term", type: DURATION, order }],
  });
}

function matchBinary(type: Type, a: unknown, b: unknown): number {
  return type.matchSync(
    new SyncReadableTap(type.toSyncBuffer(a)),
    new SyncReadableTap(type.toSyncBuffer(b)),
  );
}

/** Seeded, so that a failure can be repeated. */
function createRandomPairs(
  seed: number,
  count: number,
): [DurationValue, DurationValue][] {
  let state = seed;
  const next = (bound: number): number => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return Math.floor((state / 2 ** 32) * bound);
  };
  // Numbers around the byte boundaries, so that pairs often share bytes.
  const numbers = [0, 1, 2, 255, 256, 257, 65536, 0xffffffff];
  const nextNumber = (): number => numbers[next(numbers.length)];
  const nextDuration = (): DurationValue => ({
    months: nextNumber(),
    days: nextNumber(),
    millis: nextNumber(),
  });
  return Array.from(
    { length: count },
    () => [nextDuration(), nextDuration()],
  );
}

describe("the order of durations", () => {
  const type = createType(DURATION);

  it("is that of the binary data for 1 and 256 months", () => {
    assertEquals(type.compare(ONE, MANY), 1);
    assertEquals(matchBinary(type, ONE, MANY), 1);
  });

  it("is that of matchSync() for random pairs", () => {
    const pairs = createRandomPairs(1, 1000);
    assertEquals(
      pairs.map(([a, b]) => type.compare(a, b)),
      pairs.map(([a, b]) => matchBinary(type, a, b)),
    );
  });

  it("is that of match() for random pairs", async () => {
    const pairs = createRandomPairs(2, 1000);
    const matched = await Promise.all(pairs.map(([a, b]) =>
      type.match(
        new ReadableTap(type.toSyncBuffer(a)),
        new ReadableTap(type.toSyncBuffer(b)),
      )
    ));
    assertEquals(pairs.map(([a, b]) => type.compare(a, b)), matched);
  });

  it("is kept by a record field with order ascending", () => {
    const record = createRecord("ascending");
    assertEquals(record.compare({ term: ONE }, { term: MANY }), 1);
    assertEquals(matchBinary(record, { term: ONE }, { term: MANY }), 1);
  });

  it("is reversed by a record field with order descending", () => {
    const record = createRecord("descending");
    assertEquals(record.compare({ term: ONE }, { term: MANY }), -1);
    assertEquals(matchBinary(record, { term: ONE }, { term: MANY }), -1);
  });

  it("is left out by a record field with order ignore", () => {
    const record = createRecord("ignore");
    assertEquals(record.compare({ term: ONE }, { term: MANY }), 0);
    assertEquals(matchBinary(record, { term: ONE }, { term: MANY }), 0);
  });

  it("is kept inside an array", () => {
    const array = createType({ type: "array", items: DURATION });
    assertEquals(array.compare([ONE], [MANY]), 1);
    assertEquals(matchBinary(array, [ONE], [MANY]), 1);
  });

  it("is kept inside a union", () => {
    const union = createType(["null", DURATION]);
    // Read from binary, so that the test does not depend on the branch key.
    const wrap = (value: DurationValue): unknown =>
      union.fromSyncBuffer(
        new Uint8Array([2, ...new Uint8Array(type.toSyncBuffer(value))]).buffer,
      );
    assertEquals(union.compare(wrap(ONE), wrap(MANY)), 1);
    assertEquals(matchBinary(union, wrap(ONE), wrap(MANY)), 1);
  });
});
