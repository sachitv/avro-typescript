import { assertEquals, assertInstanceOf, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { IntType } from "../../primitive/int_type.ts";
import { StringType } from "../../primitive/string_type.ts";
import { UnionType } from "../union_type.ts";
import {
  createWriterUnionResolver,
  isWriterUnion,
} from "../writer_union_resolver.ts";

describe("isWriterUnion", () => {
  it("is true for a union", () => {
    assertEquals(isWriterUnion(createType(["null", "int"])), true);
  });

  it("is false for another type", () => {
    assertEquals(isWriterUnion(createType("int")), false);
  });
});

describe("createWriterUnionResolver", () => {
  it("gives the reason for each branch when none matches", () => {
    const error = assertThrows(() =>
      createWriterUnionResolver(
        new IntType(),
        new UnionType({ types: [new StringType(), createType("null")] }),
      ), Error);
    assertInstanceOf(error.cause, AggregateError);
    assertEquals(error.cause.errors.length, 2);
  });

  it("does not take running out of stack for a branch without a match", () => {
    class Overflowing extends IntType {
      override createResolver(): never {
        throw new RangeError("Maximum call stack size exceeded");
      }
    }
    assertThrows(
      () =>
        createWriterUnionResolver(
          new Overflowing(),
          new UnionType({ types: [new IntType(), new StringType()] }),
        ),
      RangeError,
    );
  });

  it("tries each pair of records once when they do not match", () => {
    // Each level has the next one twice: trying both takes 2 ** 40 steps.
    const chain = (leaf: SchemaLike): SchemaLike => {
      let type: SchemaLike = {
        type: "record",
        name: "Level0",
        fields: [{ name: "leaf", type: leaf }],
      };
      for (let level = 1; level <= 40; level++) {
        type = {
          type: "record",
          name: `Level${level}`,
          fields: [
            { name: "a", type: ["null", type] },
            { name: "b", type: ["null", `Level${level - 1}`] },
            { name: "leaf", type: leaf },
          ],
        };
      }
      return ["null", type];
    };
    createType(chain("string")).createResolver(createType(chain("int")));
  });
});
