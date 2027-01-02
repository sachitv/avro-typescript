import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { Type } from "../../../schemas/type.ts";
import { createType } from "../../../type/create_type.ts";
import { InvalidBlockError } from "../../container/errors.ts";
import { EmptyRecordLimit } from "../empty_record_limit.ts";

const MILLION = 1_000_000;
const NULL = createType("null");

/** A record with fields of these types. */
const record = (...types: unknown[]) =>
  createType(
    {
      type: "record",
      name: "Empty",
      fields: types.map((type, index) => ({ name: `f${index}`, type })),
    } as Parameters<typeof createType>[0],
  );

/** Checks that `count` records are allowed, and not one more. */
function assertMost(makeLimit: () => EmptyRecordLimit, count: number) {
  makeLimit().claim(0, count);
  assertThrows(() => makeLimit().claim(0, count + 1), InvalidBlockError);
}

describe("EmptyRecordLimit", () => {
  for (
    const [what, type, count] of [
      ["nulls", NULL, 10 * MILLION],
      ["records without fields", record(), 10 * MILLION],
      // The record itself, and each of its fields.
      ["records of 3 nulls", record("null", "null", "null"), 2.5 * MILLION],
    ] as [string, Type, number][]
  ) {
    it(`allows ${count} ${what}`, () => {
      assertMost(() => new EmptyRecordLimit(type), count);
    });
  }

  it("adds up the blocks of a file", () => {
    const limit = new EmptyRecordLimit(NULL);
    limit.claim(100, 4 * MILLION);
    limit.claim(200, 6 * MILLION);
    limit.claim(300, 0);
    const error = assertThrows(() => limit.claim(400, 1), InvalidBlockError);
    assertEquals(error.blockOffset, 400);
    assertEquals(
      error.message,
      "Invalid AVRO file: block at offset 400: 1 records that take no bytes, which brings the file to more than 10000000 values in such records. A maxItemsPerRecord above that allows more.",
    );
  });

  it("is raised by a higher maxItemsPerRecord, and not lowered", () => {
    assertMost(
      () => new EmptyRecordLimit(NULL, undefined, 11 * MILLION),
      11 * MILLION,
    );
    assertMost(() => new EmptyRecordLimit(NULL, undefined, 5), 10 * MILLION);
  });

  it("has no limit for records that take bytes", () => {
    for (const type of [createType("int"), record("null", "boolean")]) {
      const limit = new EmptyRecordLimit(type);
      limit.claim(0, Number.MAX_SAFE_INTEGER);
      limit.claim(0, Number.MAX_SAFE_INTEGER);
    }
  });

  it("counts the defaults that a reader schema adds", () => {
    const writer = record();
    const reader = createType({
      type: "record",
      name: "Empty",
      fields: [{
        name: "list",
        type: { type: "array", items: "int" },
        default: [1, 2, 3],
      }],
    });
    // The record, the array and its three items.
    assertMost(
      () => new EmptyRecordLimit(writer, reader.createResolver(writer)),
      2 * MILLION,
    );
  });

  it("does not read a record for a block without any", () => {
    const resolver = NULL.createResolver(NULL);
    resolver.readSync = () => {
      throw new Error("cannot be read");
    };
    const limit = new EmptyRecordLimit(NULL, resolver);
    limit.claim(0, 0);
    assertThrows(() => limit.claim(0, 1), Error, "cannot be read");
  });
});
