import {
  assert,
  assertEquals,
  assertNotStrictEquals,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { DirectSyncWritableTap } from "../../../serialization/direct_writable_tap_sync.ts";
import { createType, type SchemaLike } from "../../../type/create_type.ts";
import { CompiledReaderStrategy } from "../../complex/record_reader_strategy.ts";
import { CompiledWriterStrategy } from "../../complex/record_writer_strategy.ts";
import { RecordType } from "../../complex/record_type.ts";
import { UnionType } from "../../complex/union_type.ts";
import { ValidationError } from "../../error.ts";
import { IntType } from "../../primitive/int_type.ts";
import { NullType } from "../../primitive/null_type.ts";
import { StringType } from "../../primitive/string_type.ts";
import type { Type } from "../../type.ts";
import { getCodegen, registerCodegen } from "../codegen.ts";
import { FunctionCodegen } from "../function_codegen.ts";

/** Runs something with this code generator, or without any. */
function withCodegen<T>(codegen: FunctionCodegen | undefined, run: () => T): T {
  const previous = getCodegen();
  registerCodegen(codegen);
  try {
    return run();
  } finally {
    registerCodegen(previous);
  }
}

/**
 * Counts the functions that could not be made. The shared code then does the
 * work, which would hide a mistake in the generated code.
 */
class CountingCodegen extends FunctionCodegen {
  failures = 0;

  override generate<T>(
    ...args: Parameters<FunctionCodegen["generate"]>
  ): T | undefined {
    const result = super.generate<T>(...args);
    this.failures += Number(result === undefined);
    return result;
  }
}

/** Runs something, and returns the code that it made. */
function codeMadeBy(run: () => void): string[] {
  const made: string[] = [];
  const original = globalThis.Function;
  globalThis.Function = function (...args: string[]) {
    made.push(args.at(-1)!);
    return original(...args);
  } as unknown as FunctionConstructor;
  try {
    withCodegen(new FunctionCodegen(), run);
  } finally {
    globalThis.Function = original;
  }
  return made;
}

/** What happened: the result, or the error that was thrown. */
function outcome(run: () => unknown): unknown {
  try {
    return { result: run() };
  } catch (error) {
    const { name, message, value } = error as Error & { value?: unknown };
    return { name, message, value };
  }
}

function record(name: string, fields: unknown[]): SchemaLike {
  return { type: "record", name, fields } as SchemaLike;
}

/**
 * Checks that generated code does what the shared code does. The first value has
 * to be valid, as a mistake in the schema would make all of them fail the same.
 */
function assertSame(
  schema: SchemaLike,
  values: unknown[],
  readerSchema?: SchemaLike,
  hasMistake = false,
): void {
  const run = (codegen?: FunctionCodegen) =>
    withCodegen(codegen, () => {
      const results: unknown[] = [];
      const unchecked = createType(schema, { validate: false });
      const checked = createType(schema);
      const resolver = readerSchema === undefined
        ? undefined
        : createType(readerSchema).createResolver(checked);
      for (const value of values) {
        for (const type of [checked, unchecked]) {
          results.push(outcome(() => {
            const buffer = type.toSyncBuffer(value);
            const tap = () => new DirectSyncReadableTap(new Uint8Array(buffer));
            return [
              new Uint8Array(buffer),
              type.fromSyncBuffer(buffer),
              resolver?.readSync(tap()),
              outcome(() => type.fromSyncBuffer(buffer.slice(0, -1))),
            ];
          }));
        }
      }
      return results;
    });
  const expected = run();
  assert("result" in (expected[0] as object), Deno.inspect(expected[0]));
  const codegen = new CountingCodegen();
  assertEquals(run(codegen), expected);
  assertEquals(codegen.failures > 0, hasMistake, "could not make the code");
  // Also when the runtime refuses.
  assertEquals(withoutFunction(() => run(new FunctionCodegen())), expected);
}

/** Runs something as if the runtime did not allow `new Function`. */
function withoutFunction<T>(run: () => T, onCall = () => {}): T {
  const original = globalThis.Function;
  globalThis.Function = function () {
    onCall();
    throw new EvalError("Code generation from strings disallowed");
  } as unknown as FunctionConstructor;
  try {
    return run();
  } finally {
    globalThis.Function = original;
  }
}

const PRIMITIVES = record("P", [
  { name: "z", type: "null" },
  { name: "b", type: "boolean" },
  { name: "i", type: "int" },
  { name: "l", type: "long" },
  { name: "f", type: "float" },
  { name: "d", type: "double" },
  { name: "y", type: "bytes" },
  { name: "s", type: "string" },
  { name: "x", type: { type: "fixed", name: "Fx", size: 2 } },
  { name: "e", type: { type: "enum", name: "En", symbols: ["A", "B"] } },
  { name: "a", type: { type: "array", items: "int" } },
  { name: "m", type: { type: "map", values: "int" } },
]);
const PRIMITIVE_VALUE = {
  z: null,
  b: true,
  i: -5,
  l: 2n ** 40n,
  f: 0.5,
  d: 0.1,
  y: new Uint8Array([1, 2]),
  s: "héllo",
  x: new Uint8Array([3, 4]),
  e: "B",
  a: [1, 2],
  m: new Map([["k", 1]]),
};
const UNION = [
  "null",
  "string",
  "long",
  record("Inner", [{ name: "v", type: ["null", "int"] }]),
  { type: "array", items: "int" },
] as SchemaLike;

describe("generated code", () => {
  it("reads and writes records like the shared code", () => {
    assertSame(PRIMITIVES, [PRIMITIVE_VALUE]);
  });

  it("refuses the same field values, with the same errors", () => {
    const invalid: Record<string, unknown[]> = {
      z: [0, undefined],
      b: [1],
      i: ["1", 0.5, 2 ** 31, NaN],
      l: [1, 2n ** 63n, -(2n ** 63n) - 1n],
      f: ["1"],
      d: [1n],
      y: [[1]],
      s: [1, null],
      x: [new Uint8Array(3), "ab", [3, 4]],
      e: ["C"],
      a: [[1, "2"], {}],
      m: [new Map([["k", "v"]])],
    };
    assertSame(PRIMITIVES, [
      PRIMITIVE_VALUE,
      ...Object.entries(invalid).flatMap(([name, values]) =>
        values.map((value) => ({ ...PRIMITIVE_VALUE, [name]: value }))
      ),
      ...Object.keys(PRIMITIVE_VALUE).map((name) => {
        const { [name as "z"]: _, ...rest } = PRIMITIVE_VALUE;
        return rest;
      }),
      { ...PRIMITIVE_VALUE, l: 2n ** 63n - 1n },
      { ...PRIMITIVE_VALUE, l: -(2n ** 63n) },
      null,
      undefined,
      [],
      5,
      "record",
      Object.create({ ...PRIMITIVE_VALUE }),
    ]);
  });

  it("handles unions, alone, in records and in each other's records", () => {
    const values = [
      null,
      { string: "a" },
      { long: 5n },
      { Inner: { v: null } },
      { Inner: { v: { int: 3 } } },
      { array: [1, 2] },
      // Not valid.
      { string: 1 },
      { string: undefined },
      { string: "a", long: 1n },
      { Inner: { v: 3 } },
      { double: 1 },
      { null: null },
      // Written as null without validation.
      { null: undefined },
      {},
      "a",
      undefined,
    ];
    assertSame(UNION, values);
    assertSame(["string", "null"], [{ string: "a" }, null]);
    assertSame(["int", "string"], [{ int: 1 }, { string: "a" }, null]);
    const inRecord = record("R", [
      { name: "u", type: UNION },
      { name: "n", type: ["null", "null2"].slice(0, 1) },
    ]);
    assertSame(inRecord, values.map((u) => ({ u, n: null })));
  });

  it("accepts the same extreme values in a union", () => {
    const fixed = { type: "fixed", name: "X", size: 2 };
    const values: Record<string, unknown[]> = {
      boolean: [true, false, 0],
      int: [2 ** 31 - 1, -(2 ** 31), -0, 2 ** 31, -(2 ** 31) - 1, 0.5, NaN],
      long: [2n ** 63n - 1n, -(2n ** 63n), 2n ** 63n, -(2n ** 63n) - 1n, 1],
      float: [1.1, NaN, Infinity, -Infinity, -0, 1e300, 1n],
      double: [1.1, NaN, Infinity, -Infinity, -0, 1e300, 1n],
      bytes: [new Uint8Array(), new Uint8Array([1]), [1]],
      string: ["", "\ud800", 1],
      X: [new Uint8Array(2), new Uint8Array(1), new Uint8Array(3)],
    };
    for (const [name, [first, ...others]] of Object.entries(values)) {
      const type = name === "X" ? fixed : name;
      const wrapped = [first, ...others].map((value) => ({ [name]: value }));
      assertSame([type, "null"] as SchemaLike, wrapped);
      assertSame(
        record("R", [{ name: "u", type: [type, "null"] }]),
        wrapped.map((u) => ({ u })),
      );
    }
  });

  it("refuses a union index that does not exist", () => {
    const read = () =>
      createType(UNION).fromSyncBuffer(new Uint8Array([10]).buffer);
    assertEquals(
      withCodegen(new FunctionCodegen(), () => outcome(read)),
      withCodegen(undefined, () => outcome(read)),
    );
  });

  it("handles records in records and arrays, and records in themselves", () => {
    const node = record("Node", [
      { name: "id", type: "int" },
      { name: "next", type: ["null", "Node"], default: null },
      { name: "children", type: { type: "array", items: "Node" }, default: [] },
    ]);
    const leaf = { id: 2, next: null, children: [] };
    assertSame(node, [
      leaf,
      { id: 1, next: { Node: leaf }, children: [leaf, { id: 3 }] },
      { id: 1, next: { Node: { id: "x" } }, children: [] },
      { id: 1, next: null, children: [leaf, { ...leaf, id: "x" }] },
    ]);
    const outer = record("Outer", [
      { name: "a", type: record("A", [{ name: "s", type: "string" }]) },
      { name: "b", type: "A" },
      { name: "list", type: { type: "array", items: "A" } },
    ]);
    const a = { s: "x" };
    assertSame(outer, [
      { a, b: a, list: [a, a] },
      { a, b: undefined, list: [] },
      { a, b: { s: 1 }, list: [] },
      { a, b: a, list: [a, { s: 1 }] },
    ]);
  });

  it("reads records of an array that has several blocks", () => {
    const schema = {
      type: "array",
      items: record("I", [{ name: "x", type: "int" }]),
    } as SchemaLike;
    // One record, then two, then the end.
    const bytes = new Uint8Array([2, 2, 4, 4, 6, 0]);
    withCodegen(
      new FunctionCodegen(),
      () =>
        assertEquals(createType(schema).fromSyncBuffer(bytes.buffer), [
          { x: 1 },
          { x: 2 },
          { x: 3 },
        ]),
    );
  });

  it("fills in defaults, and gives each record its own", () => {
    const schema = record("D", [
      { name: "i", type: "int", default: 1 },
      { name: "a", type: { type: "array", items: "int" }, default: [1] },
      { name: "u", type: ["null", "string"], default: null },
      { name: "toString", type: "string", default: "t" },
      { name: "constructor", type: "int", default: 0 },
      { name: "flag", type: "boolean", default: false },
      { name: "required", type: "int" },
    ]);
    assertSame(schema, [
      { required: 1 },
      { required: 1, i: 5, a: [], u: { string: "x" }, toString: "y" },
      { required: 1, i: undefined },
      { i: 1 },
    ]);
    // Without a default, `toString` is missing here, not a function.
    const names = record("T", [
      { name: "toString", type: "string" },
      { name: "i", type: "int", default: 1 },
    ]);
    assertSame(names, [{ toString: "a" }, { i: 1 }, {}]);
    assertSame(record("T2", [{ name: "toString", type: "string" }]), [
      { toString: "a" },
      {},
    ]);
  });

  it("reads data of another schema", () => {
    const written = record("R", [
      { name: "same", type: "string" },
      { name: "droppedArray", type: { type: "array", items: "int" } },
      // Not before the array, as the data of a string could be one of ints.
      { name: "dropped", type: "string" },
      { name: "nothing", type: "null" },
      { name: "intToLong", type: "int" },
      { name: "intToFloat", type: "int" },
      { name: "intToDouble", type: "int" },
      { name: "longToDouble", type: "long" },
      { name: "floatToDouble", type: "float" },
      { name: "longToFloat", type: "long" },
      { name: "stringToBytes", type: "string" },
      { name: "inner", type: record("I", [{ name: "x", type: "int" }]) },
    ]);
    const read = record("R", [
      { name: "added", type: "int", default: 7 },
      {
        name: "addedArray",
        type: { type: "array", items: "int" },
        default: [1],
      },
      { name: "minusZero", type: "double", default: -0 },
      { name: "zero", type: "double", default: 0 },
      { name: "intToLong", type: "long" },
      { name: "intToFloat", type: "float" },
      { name: "intToDouble", type: "double" },
      { name: "longToDouble", type: "double" },
      { name: "floatToDouble", type: "double" },
      { name: "longToFloat", type: "float" },
      { name: "stringToBytes", type: "bytes" },
      { name: "same", type: "string" },
      { name: "inner", type: record("I", [{ name: "x", type: "long" }]) },
    ]);
    assertSame(written, [{
      same: "s",
      dropped: "d",
      nothing: null,
      droppedArray: [1, 2],
      intToLong: 1,
      intToFloat: 16_777_217,
      intToDouble: 3,
      longToDouble: 4n,
      floatToDouble: 0.5,
      longToFloat: 16_777_217n,
      stringToBytes: "é",
      inner: { x: 5 },
    }], read);
  });

  it("keeps defaults apart that look the same", () => {
    const fields = [
      { name: "negative", type: "double", default: -0 },
      { name: "text", type: "string", default: "-0" },
      { name: "zero", type: "double", default: 0 },
      { name: "zeroText", type: "string", default: "0" },
      { name: "no", type: "boolean", default: false },
      { name: "noText", type: "string", default: "false" },
      { name: "nothing", type: "null", default: null },
      { name: "nothingText", type: "string", default: "null" },
    ];
    // Also in the other order, as the first of two would win.
    for (const added of [fields, fields.toReversed()]) {
      assertSame(record("R", []), [{}], record("R", added));
      const read = withCodegen(
        new FunctionCodegen(),
        () =>
          createType(record("R", added))
            .createResolver(createType(record("R", [])))
            .readSync(new DirectSyncReadableTap(new Uint8Array())),
      ) as Record<string, unknown>;
      const expected = added.map((field) => [field.name, field.default]);
      assertEquals(read, Object.fromEntries(expected));
      // As assertEquals takes 0 and -0 for the same.
      assert(Object.is(read.negative, -0));
      assert(Object.is(read.zero, 0));
    }
  });

  it("gives each resolved record a default of its own", () => {
    const defaults: [SchemaLike, unknown, unknown][] = [
      [{ type: "array", items: "int" }, [1], [1]],
      [{ type: "map", values: "int" }, { k: 1 }, new Map([["k", 1]])],
      ["bytes", "a", new Uint8Array([97])],
      [
        { type: "fixed", name: "X", size: 1 } as SchemaLike,
        "a",
        new Uint8Array([97]),
      ],
      [record("Inner", [{ name: "v", type: "int" }]), { v: 1 }, { v: 1 }],
    ];
    for (const [type, value, expected] of defaults) {
      withCodegen(new FunctionCodegen(), () => {
        const resolver = createType(
          record("R", [{ name: "a", type, default: value }]),
        ).createResolver(createType(record("R", [])));
        const read = () =>
          (resolver.readSync(new DirectSyncReadableTap(new Uint8Array())) as {
            a: unknown;
          }).a;
        assertEquals(read(), expected);
        assertNotStrictEquals(read(), read());
      });
    }
  });

  it("reads fields whose type the two schemas share", () => {
    const shared = createType({ type: "array", items: "int" });
    const fields = [{ name: "a", type: shared }];
    withCodegen(new FunctionCodegen(), () => {
      const writer = createType(record("R", fields));
      const resolver = createType(record("R", fields)).createResolver(writer);
      const bytes = new Uint8Array(writer.toSyncBuffer({ a: [1] }));
      assertEquals(resolver.readSync(new DirectSyncReadableTap(bytes)), {
        a: [1],
      });
    });
  });

  it("leaves writers that check each value first to the shared code", () => {
    const strategy = new FunctionCodegen().writerStrategy;
    const context = {
      fieldNames: ["i"],
      fieldTypes: [new IntType()],
      fieldDefaultGetters: [undefined],
      fieldHasDefault: [false],
      validate: true,
      recordType: new IntType(),
      isRecord: (value: unknown): value is Record<string, unknown> =>
        typeof value === "object",
    };
    const written: unknown[] = [];
    const write = strategy.assembleSyncRecordWriter(context, [
      (_tap, value) => written.push(value),
    ]);
    write(new DirectSyncWritableTap(), { i: 5 });
    assertEquals(written, [5]);
    assertThrows(() => write(new DirectSyncWritableTap(), "x"));
  });

  it("does not run names of a schema as code", () => {
    // Schemas from files can have any name that the library does not refuse.
    const names = [
      "__proto__",
      "constructor",
      "hasOwnProperty",
      "return",
      "t",
      "v0",
    ];
    const fields = names.map((name) => ({ name, type: "int" }));
    const value = Object.fromEntries(names.map((name, i) => [name, i]));
    assertSame(record("N", fields), [value, {}]);

    // The types can also be made without the checks of createType.
    const codegen = new FunctionCodegen();
    const hostile = [
      `"];globalThis.hacked=1;//`,
      '\\";globalThis.hacked=1;//',
      "`${globalThis.hacked=1}`",
      "a\nb\u2028c",
    ];
    const read = codegen.readerStrategy.assembleSyncRecordReader(
      {
        fieldNames: hostile,
        fieldTypes: hostile.map(() => new IntType()),
      } as Parameters<
        typeof codegen.readerStrategy.assembleSyncRecordReader
      >[0],
      [],
    );
    assertEquals(
      read(new DirectSyncReadableTap(new Uint8Array([2, 4, 6, 8]))),
      Object.fromEntries(hostile.map((name, i) => [name, i + 1])),
    );
    assert(!("hacked" in globalThis));
  });

  it("does not take additions to Object.prototype for field values", () => {
    const prototype = Object.prototype as Record<string, unknown>;
    const schema = record("Account", [
      { name: "id", type: "int" },
      { name: "admin", type: "boolean", default: false },
    ]);
    for (const validate of [true, false]) {
      const [generated, shared] = [new FunctionCodegen(), undefined].map(
        (codegen) =>
          withCodegen(codegen, () => {
            const type = createType(schema, { validate });
            // The code is made here, before the addition.
            const before = type.toSyncBuffer({ id: 1, admin: true });
            prototype.admin = true;
            prototype.id = 7;
            try {
              return [
                before,
                type.toSyncBuffer({ id: 1 }),
                type.toSyncBuffer({ id: 1, admin: true }),
                outcome(() => type.toSyncBuffer({})),
              ];
            } finally {
              delete prototype.admin;
              delete prototype.id;
            }
          }),
      );
      assertEquals(generated, shared);
      assertEquals(new Uint8Array(generated[1] as ArrayBuffer)[1], 0);
    }
  });

  it("reads plain objects, whatever all objects have", () => {
    const fields = (...names: string[]) =>
      names.map((name) => ({ name, type: "int" }));
    const inner = record("Inner", fields("id", "admin"));
    // Of these, all objects have the last three from the start.
    const names = ["a", "b", "toString", "constructor", "__proto__"];
    const schema = record("Outer", [
      { name: "one", type: inner },
      { name: "union", type: ["null", "Inner"] },
      { name: "list", type: { type: "array", items: "Inner" } },
      { name: "empty", type: { type: "array", items: record("Empty", []) } },
      ...fields(...names),
    ]);
    const evolved = record("Inner", [
      ...fields("admin"),
      { name: "added", type: "int", default: 3 },
      ...fields("id"),
    ]);
    const plain = { id: 1, admin: 2 };
    const value = {
      one: plain,
      union: { Inner: plain },
      list: [plain, plain],
      empty: [{}, {}],
      ...Object.fromEntries(names.map((name, i) => [name, i])),
    };
    const codegen = new CountingCodegen();
    withCodegen(codegen, () => {
      const type = createType(schema);
      const bytes = type.toSyncBuffer(value);
      const innerType = createType(inner);
      const innerBytes = new Uint8Array(innerType.toSyncBuffer(plain));
      const resolver = createType(evolved).createResolver(innerType);
      const check = () => {
        const read = type.fromSyncBuffer(bytes) as typeof value;
        const resolved = resolver.readSync(
          new DirectSyncReadableTap(innerBytes),
        );
        // Everything that an object can have, and not only its own values.
        const describe = (object: object) => [
          Object.getPrototypeOf(object) === Object.prototype,
          Object.entries(Object.getOwnPropertyDescriptors(object)).map((
            [name, { value, ...flags }],
          ) => [name, typeof value === "object" || value, flags]),
        ];
        const literals = [
          [read, value],
          [read.one, plain],
          [read.union, value.union],
          [read.union.Inner, plain],
          [read.list[1]!, plain],
          [read.empty[1]!, {}],
          [resolved as object, { id: 1, admin: 2, added: 3 }],
        ] as const;
        for (const [object, literal] of literals) {
          assertEquals(describe(object), describe(literal));
        }
      };
      check();
      // Assigning to these would call the setter, or throw. One at a time, as
      // each of the fields has to be looked for.
      const additions: PropertyDescriptor[] = [
        { set: () => assert(false, "called a setter") },
        { value: undefined, writable: false },
      ];
      for (const name of ["id", "admin", "added", "Inner", "a", "union"]) {
        for (const addition of additions) {
          Object.defineProperty(Object.prototype, name, {
            ...addition,
            configurable: true,
          });
          try {
            check();
          } finally {
            delete (Object.prototype as Record<string, unknown>)[name];
          }
        }
      }
    });
    assertEquals(codegen.failures, 0);
  });

  it("notices one such addition, for one field and for several", () => {
    const prototype = Object.prototype as Record<string, unknown>;
    const fields = ["id", "other"].map((name) => ({ name, type: "int" }));
    for (const count of [1, 2]) {
      withCodegen(new FunctionCodegen(), () => {
        const type = createType(record("R", fields.slice(0, count)));
        type.toSyncBuffer({ id: 1, other: 2 });
        prototype.id = 7;
        try {
          assertThrows(() => type.toSyncBuffer({ other: 2 }), ValidationError);
        } finally {
          delete prototype.id;
        }
      });
    }
  });

  it("does not run getters that were added to Object.prototype", () => {
    const names = ["own", "toString"];
    const fields = names.map((name) => ({
      name,
      type: "string",
      default: "none",
    }));
    const values: object[] = [{}, { own: "a", toString: "b" }];
    for (const validate of [true, false]) {
      const [generated, shared] = [new FunctionCodegen(), undefined].map(
        (codegen) =>
          withCodegen(codegen, () => {
            const type = createType(record("R", fields), { validate });
            // The code is made here, before the additions.
            const before = values.map((value) => type.toSyncBuffer(value));
            return [
              before,
              ...names.map((name) => {
                const original = Object.getOwnPropertyDescriptor(
                  Object.prototype,
                  name,
                );
                Object.defineProperty(Object.prototype, name, {
                  get: () => assert(false, `read ${name}`),
                  configurable: true,
                });
                try {
                  return values.map((value) => type.toSyncBuffer(value));
                } finally {
                  delete (Object.prototype as Record<string, unknown>)[name];
                  if (original) {
                    Object.defineProperty(Object.prototype, name, original);
                  }
                }
              }),
            ];
          }),
      );
      assertEquals(generated, shared);
      assertEquals(generated, [generated[0], generated[0], generated[0]]);
    }
  });

  it("reads a field as often as the shared code, also when it is not valid", () => {
    for (const name of ["id", "valueOf"]) {
      for (const validate of [true, false]) {
        for (const values of [[undefined, 3], ["a", 3], [3, "a"]]) {
          const [generated, shared] = [new FunctionCodegen(), undefined].map(
            (codegen) =>
              withCodegen(codegen, () => {
                const type = createType(
                  record("R", [{ name, type: "int", default: 7 }]),
                  { validate },
                );
                let reads = 0;
                const value = Object.defineProperty({}, name, {
                  get: () => values[reads++],
                });
                return [outcome(() => type.toSyncBuffer(value)), reads];
              }),
          );
          assertEquals(generated, shared);
        }
      }
    }
  });

  it("fails for a mistake in the schema when the shared code does", () => {
    const broken = record("Broken", [{ name: "a", type: "Unknown" }]);
    const union = ["null", "int", broken] as SchemaLike;
    const values = [null, { int: 5 }, { Broken: { a: 1 } }];
    // Null values never need the record.
    assertSame(union, values, undefined, true);
    const inRecord = record("R", [{ name: "u", type: union }]);
    assertSame(inRecord, values.map((u) => ({ u })), undefined, true);
    assertSame(
      { type: "array", items: inRecord } as SchemaLike,
      [
        [{ u: null }, { u: null }],
        [{ u: { int: 5 } }],
      ],
      undefined,
      true,
    );
  });

  it("handles schemas that are nested deeply", () => {
    const depth = 1000;
    let schema: unknown = "int";
    let value: unknown = 5;
    for (let i = 0; i < depth; i++) {
      schema = record(`D${i}`, [{ name: "f", type: ["null", schema] }]);
      // Goes far enough in to need code that was left for later.
      if (i >= depth - 40) {
        value = i === depth - 40
          ? { f: null }
          : { f: { [`D${i - 1}`]: value } };
      }
    }
    assertSame(schema as SchemaLike, [value, { f: null }, { f: 1 }]);
  });

  it("handles records and unions of any size", () => {
    for (const count of [127, 128, 500, 501]) {
      const fields = Array.from({ length: count }, (_, i) => ({
        name: `f${i}`,
        type: "int",
      }));
      const value = Object.fromEntries(fields.map(({ name }, i) => [name, i]));
      const schema = record("Wide", fields);
      assertSame(schema, [value, { ...value, f9: "x" }], {
        ...schema as object,
        fields: fields.map((field) => ({ ...field, type: "double" })),
      } as SchemaLike);
      const inArray = { type: "array", items: schema } as SchemaLike;
      assertSame(inArray, [[value, value]]);

      const branches = fields.map(({ name }) => record(name, []));
      const union = branches as unknown as SchemaLike;
      assertSame(union, [{ [`f${count - 1}`]: {} }, { other: {} }]);
      const inRecord = record("U", [{ name: "u", type: union }]);
      assertSame(inRecord, [{ u: { f0: {} } }, { u: null }]);
    }
  });

  it("splits the writers of large records without changing them", () => {
    // Two more are added below. A function has at most 100.
    for (const count of [98, 99, 198, 199, 250]) {
      const fields: unknown[] = Array.from({ length: count }, (_, i) => ({
        name: `f${i}`,
        type: ["int", "string", ["null", "int"]][i % 3],
      }));
      const value: Record<string, unknown> = Object.fromEntries(
        fields.map((_, i) => [`f${i}`, [i, `${i}`, { int: i }][i % 3]]),
      );
      // The last function has defaults, and a name that every object has.
      fields.push({ name: "d", type: "int", default: 7 });
      fields.push({ name: "toString", type: "int", default: 8 });
      const { [`f${count - 1}`]: _, ...missing } = value;
      assertSame(record("Large", fields), [
        value,
        { ...value, d: 1, toString: 2 },
        { ...value, d: "x" },
        { ...value, [`f${count - 1}`]: true },
        { ...value, f0: true },
        missing,
      ]);
    }
  });

  it("calls the methods of subclasses", () => {
    class Shouting extends StringType {
      public override readSync(tap: DirectSyncReadableTap): string {
        return super.readSync(tap).toUpperCase();
      }
      public override async read(): Promise<string> {
        return await Promise.resolve("");
      }
    }
    withCodegen(new FunctionCodegen(), () => {
      const type = createType(
        {
          type: "record",
          name: "S",
          fields: [{ name: "s", type: new Shouting() }],
        },
      );
      const buffer = type.toSyncBuffer({ s: "a" });
      assertEquals(type.fromSyncBuffer(buffer), { s: "A" });
    });
  });

  it("calls the methods of a union's subclass", () => {
    class Plain extends UnionType {
      public override readSync(tap: DirectSyncReadableTap): never {
        return Object.values(super.readSync(tap)!)[0] as never;
      }
      public override async read(): Promise<never> {
        return await Promise.reject(new Error("not used"));
      }
      public override writeSyncUnchecked(
        tap: DirectSyncWritableTap,
        value: never,
      ): void {
        super.writeSyncUnchecked(tap, { int: 2 * value["int"] });
      }
      public override async writeUnchecked(): Promise<void> {}
    }
    for (const validate of [true, false]) {
      withCodegen(new FunctionCodegen(), () => {
        const u = new Plain({ types: [new NullType(), new IntType()] });
        const type = createType(record("R", [{ name: "u", type: u as Type }]), {
          validate,
        });
        const buffer = type.toSyncBuffer({ u: { int: 3 } });
        assertEquals(new Uint8Array(buffer), new Uint8Array([2, 12]));
        assertEquals(type.fromSyncBuffer(buffer), { u: 6 });
      });
    }
  });

  it("leaves records with a strategy of their own alone", () => {
    withCodegen(new FunctionCodegen(), () => {
      const type = createType(record("R", [{ name: "i", type: "int" }]), {
        readerStrategy: new CompiledReaderStrategy(),
        writerStrategy: new CompiledWriterStrategy(),
      } as never) as RecordType;
      assertEquals(
        type.fromSyncBuffer(type.toSyncBuffer({ i: 1 })),
        { i: 1 },
      );
    });
  });

  it("writes records inside a subclass with its own way to write", () => {
    class Doubling extends RecordType {
      public override writeSyncUnchecked(
        tap: Parameters<RecordType["writeSyncUnchecked"]>[0],
        value: Record<string, unknown>,
      ): void {
        super.writeSyncUnchecked(tap, { i: 2 * (value.i as number) });
      }
      public override async writeUnchecked(): Promise<void> {}
    }
    withCodegen(new FunctionCodegen(), () => {
      const doubling = new Doubling({
        fullName: "D",
        namespace: "",
        aliases: [],
        fields: [{ name: "i", type: new IntType() }],
      });
      const outer = createType(
        record("O", [{ name: "d", type: doubling as Type }]),
      );
      assertEquals(
        new Uint8Array(outer.toSyncBuffer({ d: { i: 3 } })),
        new Uint8Array([12]),
      );
      assertThrows(
        () => outer.toSyncBuffer({ d: { i: "x" } }),
        ValidationError,
      );
    });
  });
});

// The shared code gives the same results, only slower, so the tests above would
// not notice if it did more of the work than it should.
describe("what is left to the shared code", () => {
  const ints = (count: number, type = "int") =>
    Array.from({ length: count }, (_, i) => ({ name: `f${i}`, type }));
  const valueOf = (count: number) =>
    Object.fromEntries(ints(count).map(({ name }, i) => [name, i]));

  it("is nothing for types with a tap method, unions and records", () => {
    const inner = record("Inner", [
      { name: "x", type: { type: "fixed", name: "X", size: 2 } },
      { name: "u", type: ["null", "int", "string"] },
    ]);
    const schema = record("Outer", [
      ...["null", "boolean", "int", "long", "float", "double", "bytes"]
        .map((type) => ({ name: type, type })),
      { name: "string", type: "string" },
      { name: "inner", type: inner },
      { name: "optional", type: ["null", "Inner"] },
    ]);
    const x = new Uint8Array(2);
    const value = {
      null: null,
      boolean: true,
      int: 1,
      long: 1n,
      float: 1,
      double: 1,
      bytes: x,
      string: "a",
      inner: { x, u: { int: 1 } },
      optional: { Inner: { x, u: null } },
    };
    const made = codeMadeBy(() => {
      const type = createType(schema);
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
    });
    // A reader and a writer for each of the two records.
    assertEquals(made.length, 4);
    for (const code of made) {
      assert(!/\.(read|write)Sync/.test(code), code);
    }

    const [unchecked] = codeMadeBy(() => {
      createType(
        record("R", [
          { name: "s", type: "string" },
          { name: "u", type: ["null", "int"] },
        ]),
        { validate: false },
      ).toSyncBuffer({ s: "a", u: { int: 1 } });
    });
    assert(unchecked!.includes("t.writeString("), unchecked);
    assert(unchecked!.includes("t.writeInt(v)"), unchecked);
  });

  it("is nothing for fields of another schema that are as easy to read", () => {
    const fields = ["int", "string", "bytes"].map((type) => ({
      name: type,
      type,
    }));
    const [code] = codeMadeBy(() => {
      const writer = createType(
        record("R", [...fields, { name: "n", type: "null" }, {
          name: "old",
          type: "long",
        }]),
      );
      const reader = createType(record("R", [
        ...fields,
        { name: "new", type: "int", default: 1 },
      ]));
      const resolver = reader.createResolver(writer);
      const bytes = new Uint8Array([2, 2, 97, 0, 6]);
      assertEquals(resolver.readSync(new DirectSyncReadableTap(bytes)), {
        int: 1,
        string: "a",
        bytes: new Uint8Array(),
        new: 1,
      });
    });
    assert(!/Sync|getDefault/.test(code!), code);
    assert(code!.includes("t.skipLong()"), code);
  });

  it("is every record and union that is too large", () => {
    const usesCode = (run: () => void) => codeMadeBy(run).length > 0;
    for (const [count, expected] of [[127, true], [128, false]] as const) {
      const bytes = new Uint8Array(count);
      const schema = record("R", ints(count));
      const list = { type: "array", items: schema } as SchemaLike;
      assertEquals(
        usesCode(() => createType(schema).fromSyncBuffer(bytes.buffer)),
        expected,
      );
      const inList = new Uint8Array([2, ...bytes, 0]).buffer;
      // With a constructor and not a literal, for the reason at `newObject`.
      assertEquals(
        codeMadeBy(() => createType(list).fromSyncBuffer(inList))
          .some((code) => /result\[i\] = new f\d+\(/.test(code)),
        expected,
      );
      // Too large for either of the two schemas.
      for (const [from, to] of [[count, 1], [1, count]] as const) {
        const fields = ints(to).map((field) => ({ ...field, default: 0 }));
        assertEquals(
          usesCode(() =>
            createType(record("R", fields))
              .createResolver(createType(record("R", ints(from))))
              .readSync(new DirectSyncReadableTap(bytes))
          ),
          expected,
        );
      }
    }
    for (const [count, expected] of [[500, true], [501, false]] as const) {
      for (const validate of [true, false]) {
        const type = () => createType(record("R", ints(count)), { validate });
        assertEquals(
          usesCode(() => type().toSyncBuffer(valueOf(count))),
          expected,
        );
      }
      const union = ints(count).map(({ name }) => record(name, []));
      const type = () => createType(union as unknown as SchemaLike);
      const writes = codeMadeBy(() => type().toSyncBuffer({ f0: {} }));
      assertEquals(writes.some((code) => code.includes('f1"')), expected);
    }
  });

  it("is every record that is nested too deeply, for the moment", () => {
    const codegen = new FunctionCodegen();
    const isDeep: boolean[] = [];
    const nest = (depth: number): void => {
      codegen.generate("", (source) => {
        isDeep.push(source.isDeep);
        if (depth > 1) nest(depth - 1);
        return "";
      });
    };
    nest(17);
    assertEquals(isDeep, [...Array(16).fill(false), true]);
    // It counts from the start again after that.
    isDeep.length = 0;
    nest(1);
    assertEquals(isDeep, [false]);
  });

  it("is nothing of a large record, which takes several functions", () => {
    for (const [count, functions] of [[100, 1], [101, 3], [200, 3]] as const) {
      const [code] = codeMadeBy(() => {
        createType(record("R", ints(count))).toSyncBuffer(valueOf(count));
      });
      assertEquals(code!.match(/\bfunction\b/g)?.length, functions);
    }
  });
});

describe("when the runtime does not allow new Function", () => {
  it("tries it once, and then not again", () => {
    let calls = 0;
    withoutFunction(() =>
      withCodegen(new FunctionCodegen(), () => {
        for (const name of ["A", "B"]) {
          const type = createType(record(name, [{ name: "u", type: UNION }]));
          const value = { u: { string: "a" } };
          assertEquals(type.fromSyncBuffer(type.toSyncBuffer(value)), value);
        }
      }), () => calls++);
    assertEquals(calls, 1);
  });
});

describe("when a lot of code has been made", () => {
  it("uses the shared code for new types", () => {
    const codegen = new FunctionCodegen(1500);
    let made = 0;
    for (let i = 0; i < 10; i++) {
      made += codegen.generate("", () => `return ${i}`) ? 1 : 0;
    }
    assertEquals(made, 3);
    const type = withCodegen(codegen, () => createType(PRIMITIVES));
    assertEquals(
      type.fromSyncBuffer(type.toSyncBuffer(PRIMITIVE_VALUE)),
      PRIMITIVE_VALUE,
    );
  });
});

describe("when the call stack is almost full", () => {
  it("uses the shared code, and makes code again later", () => {
    const codegen = new FunctionCodegen();
    const schema = record("S", [{ name: "a", type: "int" }]);
    const write = () => createType(schema).toSyncBuffer({ a: 1 });
    withCodegen(codegen, () => {
      const original = globalThis.Function;
      globalThis.Function = function () {
        throw new RangeError("Maximum call stack size exceeded");
      } as unknown as FunctionConstructor;
      try {
        assertEquals(new Uint8Array(write()), new Uint8Array([2]));
      } finally {
        globalThis.Function = original;
      }
    });
    assertStrictEquals(
      codegen.generate<() => number>("", () => "return 1")?.(),
      1,
    );
  });
});

describe("generated writers", () => {
  it("reports errors of a value, also after the code is made", () => {
    withCodegen(new FunctionCodegen(), () => {
      const type = createType(PRIMITIVES);
      type.toSyncBuffer(PRIMITIVE_VALUE);
      assertThrows(() => type.toSyncBuffer({ ...PRIMITIVE_VALUE, i: "x" }));
    });
  });
});
