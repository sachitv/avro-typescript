import {
  assert,
  assertEquals,
  assertFalse,
  assertRejects,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../../avro_reader.ts";
import { AvroWriter } from "../../avro_writer.ts";
import { SyncAvroWriter } from "../../avro_writer_sync.ts";
import {
  CompiledWriterStrategy,
  InterpretedWriterStrategy,
} from "../../schemas/complex/record_writer_strategy.ts";
import { ValidationError } from "../../schemas/error.ts";
import type { Type } from "../../schemas/type.ts";
import { InMemoryWritableBuffer } from "../../serialization/buffers/in_memory_buffer.ts";
import { SyncInMemoryWritableBuffer } from "../../serialization/buffers/in_memory_buffer_sync.ts";
import { ReadableTap, WritableTap } from "../../serialization/tap.ts";
import { SyncWritableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

// The specification, on the default of a record field: "A default value for
// this field, only used when reading instances that lack the field for schema
// evolution purposes. The presence of a default value does not make the field
// optional at encoding time."

const POINT = {
  type: "record",
  name: "Point",
  fields: [
    { name: "x", type: "int" },
    { name: "y", type: "int", default: 9 },
  ],
};

const MISSING = "the field is missing; cloneFromValue() fills in its default";
const INHERITED = "the field is inherited; set it on the value itself";

/** The value of y is inherited, so it is not a property of the point itself. */
class PointWithGetter {
  x = 1;
  get y(): number {
    return 2;
  }
}

/** Every way to write one value. */
const WRITES: Record<string, (type: Type, value: unknown) => Promise<unknown>> =
  {
    "toBuffer()": (type, value) => type.toBuffer(value),
    "toSyncBuffer()": async (type, value) => await type.toSyncBuffer(value),
    "write()": (type, value) =>
      type.write(new WritableTap(new ArrayBuffer(64)), value),
    "writeSync()": async (type, value) =>
      await type.writeSync(new SyncWritableTap(new ArrayBuffer(64)), value),
  };

const OPTIONS = {
  "the compiled strategy": { writerStrategy: new CompiledWriterStrategy() },
  "the compiled strategy without validation": {
    writerStrategy: new CompiledWriterStrategy(),
    validate: false,
  },
  "the interpreted strategy": {
    writerStrategy: new InterpretedWriterStrategy(),
  },
  "the interpreted strategy without validation": {
    writerStrategy: new InterpretedWriterStrategy(),
    validate: false,
  },
};

for (const [optionsName, options] of Object.entries(OPTIONS)) {
  for (const [writeName, write] of Object.entries(WRITES)) {
    describe(`${writeName} with ${optionsName}`, () => {
      it("refuses a missing field that has a default", async () => {
        const type = createType(POINT, options);
        await assertRejects(
          () => write(type, { x: 1 }),
          ValidationError,
          `y (${MISSING})`,
        );
      });

      it("refuses a missing field without a default", async () => {
        const type = createType(POINT, options);
        await assertRejects(
          () => write(type, { y: 1 }),
          ValidationError,
          "x (the field is missing)",
        );
      });

      it("refuses a class getter", async () => {
        const type = createType(POINT, options);
        await assertRejects(
          () => write(type, new PointWithGetter()),
          ValidationError,
          `y (${INHERITED})`,
        );
      });

      it("does not call an inherited getter", async () => {
        const type = createType(POINT, options);
        const value = Object.create({
          get y() {
            throw new Error("The getter was called.");
          },
        }, { x: { value: 1 } });
        await assertRejects(
          () => write(type, value),
          ValidationError,
          `y (${INHERITED})`,
        );
      });

      it("refuses undefined for a field that has a default", async () => {
        const type = createType(POINT, options);
        await assertRejects(() => write(type, { x: 1, y: undefined }));
      });

      it("refuses a missing field called toString", async () => {
        const fields = [{ name: "toString", type: "string", default: "" }];
        const type = createType(
          { type: "record", name: "Named", fields },
          options,
        );
        await assertRejects(
          () => write(type, {}),
          ValidationError,
          `toString (${MISSING})`,
        );
      });

      it("refuses a missing field in a nested record", async () => {
        const fields = [{ name: "point", type: POINT }];
        const type = createType(
          { type: "record", name: "Outer", fields },
          options,
        );
        await assertRejects(
          () => write(type, { point: { x: 1 } }),
          ValidationError,
          MISSING,
        );
      });

      it("refuses a missing field in an array", async () => {
        const type = createType({ type: "array", items: POINT }, options);
        await assertRejects(
          () => write(type, [{ x: 1 }]),
          ValidationError,
          MISSING,
        );
      });

      it("refuses a missing field in a map", async () => {
        const type = createType({ type: "map", values: POINT }, options);
        await assertRejects(
          () => write(type, new Map([["a", { x: 1 }]])),
          ValidationError,
          MISSING,
        );
      });

      it("refuses a missing field in a union", async () => {
        const type = createType(["null", POINT], options);
        await assertRejects(
          () => write(type, { Point: { x: 1 } }),
          ValidationError,
          MISSING,
        );
      });
    });
  }

  describe(`a complete record with ${optionsName}`, () => {
    it("is written with its own values", () => {
      const type = createType(POINT, options);
      assertEquals(
        new Uint8Array(type.toSyncBuffer({ x: 1, y: 2 })),
        new Uint8Array([2, 4]),
      );
    });

    it("can have a getter of its own", () => {
      const type = createType(POINT, options);
      const value = {
        x: 1,
        get y() {
          return 2;
        },
      };
      assertEquals(
        new Uint8Array(type.toSyncBuffer(value)),
        new Uint8Array([2, 4]),
      );
    });

    it("can be an instance of a class", () => {
      const type = createType(POINT, options);
      class Point {
        x = 1;
        y = 2;
      }
      assertEquals(
        new Uint8Array(type.toSyncBuffer(new Point())),
        new Uint8Array([2, 4]),
      );
    });
  });
}

describe("isValid() of a record with a missing field", () => {
  it("is false if the field has a default", () => {
    assertFalse(createType(POINT).isValid({ x: 1 }));
  });

  it("is false for a class getter", () => {
    assertFalse(createType(POINT).isValid(new PointWithGetter()));
  });

  it("gives the hook the path and the reason", () => {
    const reports: unknown[] = [];
    createType(["null", POINT]).isValid({ Point: { x: 1 } }, {
      errorHook: (path, value, _type, reason) =>
        reports.push({ path, value, reason }),
    });
    assertEquals(reports, [
      { path: ["Point", "y"], value: undefined, reason: MISSING },
    ]);
  });
});

describe("a file writer", () => {
  it("refuses a missing field and keeps the records before it", async () => {
    const buffer = new InMemoryWritableBuffer(new ArrayBuffer(1024));
    const writer = AvroWriter.toBuffer(buffer, { schema: POINT });
    await writer.append({ x: 1, y: 2 });
    const error = await assertRejects(() => writer.append({ x: 3 }));
    await writer.close();

    assert((error as Error).cause instanceof ValidationError);
    const reader = AvroReader.fromBuffer(buffer.getBufferCopy());
    assertEquals(await Array.fromAsync(reader.iterRecords()), [{ x: 1, y: 2 }]);
  });

  it("refuses a missing field synchronously", () => {
    const writer = SyncAvroWriter.toBuffer(
      new SyncInMemoryWritableBuffer(new ArrayBuffer(1024)),
      { schema: POINT },
    );
    const error = assertThrows(() => writer.append({ x: 3 }));
    assert((error as Error).cause instanceof ValidationError);
  });
});

describe("cloneFromValue()", () => {
  it("fills in a default, so that the record can be written", () => {
    const type = createType(POINT);
    const buffer = type.toSyncBuffer(type.cloneFromValue({ x: 1 }));
    assertEquals(type.fromSyncBuffer(buffer), { x: 1, y: 9 });
  });

  it("fills in a default inside other types", () => {
    const type = createType({
      type: "array",
      items: { type: "map", values: ["null", POINT] },
    });
    assertEquals(
      type.cloneFromValue([new Map([["a", { Point: { x: 1 } }]])]),
      [new Map([["a", { Point: { x: 1, y: 9 } }]])],
    );
  });

  it("fills in the default of a field called toString", () => {
    const fields = [{ name: "toString", type: "int", default: 9 }];
    const type = createType({ type: "record", name: "Named", fields });
    assertEquals(Object.entries(type.cloneFromValue({}) as object), [
      ["toString", 9],
    ]);
  });

  it("refuses a class getter instead of using the default", () => {
    assertThrows(
      () => createType(POINT).cloneFromValue(new PointWithGetter()),
      Error,
      "Record field y is inherited. Set it on the value itself.",
    );
  });
});

describe("compare()", () => {
  it("uses the default of a missing field", () => {
    assertEquals(createType(POINT).compare({ x: 1 }, { x: 1, y: 9 }), 0);
  });

  it("refuses a class getter instead of using the default", () => {
    assertThrows(
      () => createType(POINT).compare({ x: 1, y: 2 }, new PointWithGetter()),
      Error,
      "Record field y is inherited. Set it on the value itself.",
    );
  });
});

describe("a default in a schema", () => {
  const lineWithDefault = (value: unknown) => ({
    type: "record",
    name: "Line",
    fields: [{ name: "start", type: POINT, default: value }],
  });

  // The specification does not say if this is allowed. Java accepts it, and C++
  // refuses the schema. This library does what Java does, on purpose.
  it("can leave out a field that has a default", () => {
    const type = createType(lineWithDefault({ x: 1 }));
    assertEquals(type.cloneFromValue({}), { start: { x: 1, y: 9 } });
  });

  it("is written in full, as C++ needs it", () => {
    const json = createType(lineWithDefault({ x: 1 })).toJSON() as {
      fields: { default: unknown }[];
    };
    assertEquals(json.fields[0].default, { x: 1, y: 9 });
  });

  it("cannot be an object with a class getter", () => {
    const type = createType(lineWithDefault(new PointWithGetter()));
    assertThrows(
      () => type.cloneFromValue({}),
      Error,
      "Record field y is inherited. Set it on the value itself.",
    );
  });

  it("is still used to read data that lacks the field", async () => {
    const writer = createType({ ...POINT, fields: POINT.fields.slice(0, 1) });
    const reader = createType(POINT);
    const tap = new ReadableTap(writer.toSyncBuffer({ x: 1 }));

    assertEquals(await reader.createResolver(writer).read(tap), {
      x: 1,
      y: 9,
    });
  });
});
