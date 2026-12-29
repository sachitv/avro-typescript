import {
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaLike } from "../create_type.ts";
import type { FixedType } from "../../schemas/complex/fixed_type.ts";
import { RecordType } from "../../schemas/complex/record_type.ts";
import type { Type } from "../../schemas/type.ts";
import {
  HEADER_TYPE,
  MAGIC_BYTES,
} from "../../serialization/avro_constants.ts";
import { AvroFileParser } from "../../serialization/avro_file_parser.ts";
import { SyncAvroFileParser } from "../../serialization/avro_file_parser_sync.ts";

/*
 * The Avro specification, on schema declarations: a schema is represented by
 * "a JSON object, of the form: {"type": "typeName", ...attributes...} where
 * typeName is either a primitive or derived type name". "request" is neither.
 * It is a part of a message in a protocol: "a list of named, typed parameter
 * schemas", processed "equivalently to an anonymous record".
 */
const REQUEST = { type: "request", name: "R", fields: [] };

const SCHEMAS_WITH_A_REQUEST: [string, SchemaLike][] = [
  ["alone", REQUEST],
  ["inside another object", { type: REQUEST }],
  ["with a logical type", { ...REQUEST, logicalType: "date" }],
  ["as the items of an array", { type: "array", items: REQUEST }],
  ["as the values of a map", { type: "map", values: REQUEST }],
  ["as a branch of a union", ["null", REQUEST]],
];

const UNDEFINED = "Undefined Avro type reference: request";

// A record reads its fields when they are first used.
function getFieldType(type: SchemaLike): Type {
  const record = createType({
    type: "record",
    name: "Outer",
    fields: [{ name: "f", type }],
  }) as RecordType;
  return record.getField("f")!.getType();
}

function createHeader(schema: SchemaLike): ArrayBuffer {
  const meta = new Map([
    ["avro.schema", new TextEncoder().encode(JSON.stringify(schema))],
  ]);
  return HEADER_TYPE.toSyncBuffer({
    magic: MAGIC_BYTES.slice(),
    meta,
    sync: new Uint8Array(16),
  });
}

describe("request as the type of a schema", () => {
  for (const [place, schema] of SCHEMAS_WITH_A_REQUEST) {
    it(`is refused ${place}`, () => {
      assertThrows(() => createType(schema), Error, UNDEFINED);
    });

    it(`is refused ${place} in the field of a record`, () => {
      assertThrows(() => getFieldType(schema), Error, UNDEFINED);
    });
  }

  it("is refused by the parser in a file header", async () => {
    const parser = new AvroFileParser(createHeader(REQUEST));
    await assertRejects(() => parser.getHeader(), Error, UNDEFINED);
  });

  it("is refused by the sync parser in a file header", () => {
    const parser = new SyncAvroFileParser(createHeader(REQUEST));
    assertThrows(() => parser.getHeader(), Error, UNDEFINED);
  });
});

describe("a type that is named request", () => {
  const named = { type: "fixed", name: "request", size: 1 };

  it("can be referred to by its name", () => {
    const registry = new Map<string, Type>();
    const type = createType(named, { registry });
    assertStrictEquals(createType("request", { registry }), type);
  });

  it("can be referred to by an object", () => {
    const registry = new Map<string, Type>();
    const type = createType(named, { registry });
    assertStrictEquals(createType({ type: "request" }, { registry }), type);
  });
});

describe("a reference inside a record to a type named request", () => {
  function getReferencedName(name: string): string {
    const record = createType({
      type: "record",
      name,
      fields: [
        { name: "a", type: { type: "fixed", name: "request", size: 1 } },
        { name: "b", type: { type: "request" } },
      ],
    }) as RecordType;
    const type = record.getField("b")!.getType() as FixedType;
    return type.getFullName();
  }

  it("finds the type", () => {
    assertEquals(getReferencedName("Outer"), "request");
  });

  it("finds the type in the namespace of the record", () => {
    assertEquals(getReferencedName("p.Outer"), "p.request");
  });
});

describe("an error", () => {
  it("is still a schema type", () => {
    const type = createType({ type: "error", name: "E", fields: [] });
    assertInstanceOf(type, RecordType);
  });
});
