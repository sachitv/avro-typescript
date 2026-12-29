import {
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType, type SchemaObject } from "../create_type.ts";
import type { NamedType } from "../../schemas/complex/named_type.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";
import type { Type } from "../../schemas/type.ts";
import {
  BLOCK_TYPE,
  HEADER_TYPE,
  MAGIC_BYTES,
} from "../../serialization/avro_constants.ts";
import { AvroFileParser } from "../../serialization/avro_file_parser.ts";
import { SyncAvroFileParser } from "../../serialization/avro_file_parser_sync.ts";

/*
 * The Avro specification, on the attributes of records and enums: "namespace, a
 * JSON string that qualifies the name (optional)", and of fixed types: "a
 * string that qualifies the name". On names: "If the name specified contains a
 * dot, then it is assumed to be a fullname, and any namespace also specified is
 * ignored." And on references: "if they contain a dot they are a fullname, if
 * they do not contain a dot, the namespace is the namespace of the enclosing
 * definition."
 */
const NAMED_TYPES = [
  { type: "record", name: "N", fields: [] },
  { type: "error", name: "N", fields: [] },
  { type: "enum", name: "N", symbols: ["A"] },
  { type: "fixed", name: "N", size: 1 },
];

const INVALID_NAMESPACES = [5, 0, true, false, null, [], ["a"], {}];

function getFullName(schema: SchemaObject): string {
  return (createType(schema) as NamedType).getFullName();
}

function createOuter(nested: SchemaObject): RecordType {
  return createType({
    type: "record",
    name: "o.Outer",
    fields: [{ name: "f", type: nested }],
  }) as RecordType;
}

function getNestedName(nested: SchemaObject): string {
  const type = createOuter(nested).getField("f")!.getType() as NamedType;
  return type.getFullName();
}

// Two enums named N, one in the enclosing namespace and one outside it, and
// then a reference.
function createWithReference(reference: SchemaObject): SchemaObject {
  return {
    type: "record",
    name: "o.Outer",
    fields: [
      { name: "a", type: { type: "enum", name: "N", symbols: ["A", "B"] } },
      { name: "x", type: { type: "enum", name: "q.N", symbols: ["X", "Y"] } },
      { name: "b", type: reference },
    ],
  };
}

// A record reads its fields when they are first used, and a reference to a
// type is read only then.
function getReferencedName(reference: SchemaObject): string {
  const record = createType(createWithReference(reference)) as RecordType;
  const type = record.getField("b")!.getType() as NamedType;
  return type.getFullName();
}

// A record with a reference to a type that is only in another namespace.
function getNameOnlyElsewhere(): Type {
  const record = createType({
    type: "record",
    name: "o.Outer",
    fields: [
      { name: "x", type: { type: "enum", name: "q.N", symbols: ["X"] } },
      { name: "b", type: { type: "N", namespace: "q" } },
    ],
  }) as RecordType;
  return record.getField("b")!.getType();
}

function createHeader(schema: SchemaObject): ArrayBuffer {
  const meta = new Map([
    ["avro.schema", new TextEncoder().encode(JSON.stringify(schema))],
  ]);
  return HEADER_TYPE.toSyncBuffer({
    magic: MAGIC_BYTES.slice(),
    meta,
    sync: new Uint8Array(16),
  });
}

for (const schema of NAMED_TYPES) {
  describe(`the namespace of a type: ${schema.type}`, () => {
    for (const namespace of INVALID_NAMESPACES) {
      const given = JSON.stringify(namespace);

      it(`cannot be ${given}`, () => {
        assertThrows(
          () => createType({ ...schema, namespace }),
          Error,
          "The namespace of N must be a string: ",
        );
      });

      it(`cannot be ${given} in a nested type`, () => {
        assertThrows(
          () => createOuter({ ...schema, namespace }),
          Error,
          "The namespace of N must be a string: ",
        );
      });

      it(`is ignored as ${given} when the name has a dot`, () => {
        assertEquals(
          getFullName({ ...schema, name: "p.N", namespace }),
          "p.N",
        );
      });
    }

    it("can be a string", () => {
      assertEquals(getFullName({ ...schema, namespace: "p" }), "p.N");
    });

    it("can be an empty string", () => {
      assertEquals(getFullName({ ...schema, namespace: "" }), "N");
    });

    it("can be left out", () => {
      assertEquals(getFullName(schema), "N");
    });

    it("can be undefined", () => {
      assertEquals(getFullName({ ...schema, namespace: undefined }), "N");
    });

    it("is inherited by a nested type that leaves it out", () => {
      assertEquals(getNestedName(schema), "o.N");
    });

    it("is the null namespace in a nested type that gives an empty one", () => {
      assertEquals(getNestedName({ ...schema, namespace: "" }), "N");
    });
  });
}

describe("the namespace of a reference", () => {
  it("is not read when it is a string", () => {
    assertEquals(getReferencedName({ type: "N", namespace: "q" }), "o.N");
  });

  for (const namespace of INVALID_NAMESPACES) {
    it(`is not read when it is ${JSON.stringify(namespace)}`, () => {
      assertEquals(getReferencedName({ type: "N", namespace }), "o.N");
    });
  }

  it("is not read when the name has a dot", () => {
    assertEquals(getReferencedName({ type: "q.N", namespace: "o" }), "q.N");
  });

  it("does not find a type that is only in that namespace", () => {
    assertThrows(
      () => getNameOnlyElsewhere(),
      Error,
      "Undefined Avro type reference: N",
    );
  });
});

describe("a file with a reference that has its own namespace", () => {
  const header = new Uint8Array(
    createHeader(createWithReference({ type: "N", namespace: "q" })),
  );
  const block = new Uint8Array(BLOCK_TYPE.toSyncBuffer({
    count: 1n,
    data: new Uint8Array([0, 0, 2]),
    sync: new Uint8Array(16),
  }));
  const file = new Uint8Array([...header, ...block]);
  const expected = [{ a: "A", x: "X", b: "B" }];

  it("is read with the enclosing namespace by the parser", async () => {
    const parser = new AvroFileParser(file);
    assertEquals(await Array.fromAsync(parser.iterRecords()), expected);
  });

  it("is read with the enclosing namespace by the sync parser", () => {
    const parser = new SyncAvroFileParser(file);
    assertEquals([...parser.iterRecords()], expected);
  });
});

describe("a file header with a namespace that is not a string", () => {
  const header = createHeader({
    type: "record",
    name: "R",
    namespace: 5,
    fields: [],
  });
  const message = "Invalid AVRO file header: invalid avro.schema: " +
    "The namespace of R must be a string: 5";

  it("is refused by the parser", async () => {
    const parser = new AvroFileParser(header);
    await assertRejects(() => parser.getHeader(), Error, message);
  });

  it("is refused by the sync parser", () => {
    const parser = new SyncAvroFileParser(header);
    assertThrows(() => parser.getHeader(), Error, message);
  });
});

describe("the namespace option of createType()", () => {
  it("is the enclosing namespace of a reference", () => {
    const registry = new Map();
    createType({ type: "fixed", name: "N", size: 1 }, { registry });
    const inner = createType({ type: "fixed", name: "x.N", size: 2 }, {
      registry,
    });
    const reference = { type: "N", namespace: "" };
    assertStrictEquals(
      createType(reference, { registry, namespace: "x" }),
      inner,
    );
  });
});
