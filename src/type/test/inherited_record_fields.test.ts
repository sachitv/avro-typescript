import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  CompiledWriterStrategy,
  InterpretedWriterStrategy,
} from "../../schemas/complex/record_writer_strategy.ts";
import type { Type } from "../../schemas/type.ts";
import { WritableTap } from "../../serialization/tap.ts";
import { SyncWritableTap } from "../../serialization/tap_sync.ts";
import { createType } from "../create_type.ts";

const POINT = {
  type: "record",
  name: "Point",
  fields: [
    { name: "x", type: "int" },
    { name: "y", type: "int", default: 9 },
  ],
};

/** The value of y is inherited, so it is not a property of the point itself. */
class PointWithGetter {
  x = 1;
  get y(): number {
    return 2;
  }
}

/** Every way to write one value. */
const WRITES: Record<
  string,
  (type: Type, value: unknown) => Promise<ArrayBuffer>
> = {
  "toBuffer()": (type, value) => type.toBuffer(value),
  "toSyncBuffer()": async (type, value) => await type.toSyncBuffer(value),
  "write()": async (type, value) => {
    const buffer = new ArrayBuffer(2);
    await type.write(new WritableTap(buffer), value);
    return buffer;
  },
  "writeSync()": async (type, value) => {
    const buffer = new ArrayBuffer(2);
    await type.writeSync(new SyncWritableTap(buffer), value);
    return buffer;
  },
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
      it("writes the value of a class getter, not the default", async () => {
        const type = createType(POINT, options);
        const buffer = await write(type, new PointWithGetter());
        assertEquals(type.fromSyncBuffer(buffer), { x: 1, y: 2 });
      });

      it("writes the default of a missing field", async () => {
        const type = createType(POINT, options);
        const buffer = await write(type, { x: 1 });
        assertEquals(type.fromSyncBuffer(buffer), { x: 1, y: 9 });
      });
    });
  }
}

describe("a field called toString", () => {
  it("gets its default when it is missing", () => {
    const fields = [{ name: "toString", type: "int", default: 9 }];
    const type = createType({ type: "record", name: "Named", fields });
    assertEquals(new Uint8Array(type.toSyncBuffer({})), new Uint8Array([18]));
  });
});

describe("a record default in a schema", () => {
  const line = createType({
    type: "record",
    name: "Line",
    fields: [{ name: "start", type: POINT, default: { x: 1 } }],
  });

  // The specification does not say if this is allowed. Java accepts it, and C++
  // refuses the schema. This library does what Java does, on purpose.
  it("can leave out a field that has a default", () => {
    assertEquals(line.cloneFromValue({}), { start: { x: 1, y: 9 } });
  });

  it("is written in full, as C++ needs it", () => {
    const json = line.toJSON() as { fields: { default: unknown }[] };
    assertEquals(json.fields[0].default, { x: 1, y: 9 });
  });
});
