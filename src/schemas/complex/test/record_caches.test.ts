import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ReadBufferError } from "../../../serialization/buffers/buffer_error.ts";
import { InMemoryReadableBuffer } from "../../../serialization/buffers/in_memory_buffer.ts";
import { DirectSyncReadableTap } from "../../../serialization/direct_tap_sync.ts";
import { DirectSyncWritableTap } from "../../../serialization/direct_writable_tap_sync.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { TestTap } from "../../../serialization/test/test_tap.ts";
import { createType } from "../../../type/create_type.ts";
import type { CheckedSyncWriter } from "../../codegen/codegen.ts";
import { ValidationError } from "../../error.ts";
import {
  CompiledWriterStrategy,
  type RecordWriterStrategy,
} from "../record_writer_strategy.ts";

const ENDLESS = {
  type: "record",
  name: "Endless",
  fields: [{ name: "i", type: "int" }, { name: "next", type: "Endless" }],
};

describe("a record that directly contains itself", () => {
  // No value can be complete, so these all have to fail, and not by running
  // into a reader or writer that is still being made.
  const value = { i: 1, next: { i: 2, next: { i: "3" } } };
  const bytes = new Uint8Array([2, 4, 6]);

  it("is read until the data ends", async () => {
    const type = createType(ENDLESS);
    assertThrows(
      () => type.readSync(new DirectSyncReadableTap(bytes)),
      ReadBufferError,
    );
    const tap = new ReadableTap(new InMemoryReadableBuffer(bytes.buffer));
    await assertRejects(() => type.read(tap), ReadBufferError);
  });

  it("is written until a field is missing", async () => {
    for (const validate of [true, false]) {
      const type = createType(ENDLESS, { validate });
      assertThrows(() => type.toSyncBuffer(value));
      assertThrows(() => type.writeSync(new DirectSyncWritableTap(), value));
      const tap = new TestTap(new ArrayBuffer(16));
      await assertRejects(() => type.write(tap, value));
    }
  });
});

describe("a strategy that cannot make a checked writer", () => {
  it("is asked again the next time", () => {
    let calls = 0;
    class FailsOnce extends CompiledWriterStrategy {
      public override assembleCheckedSyncRecordWriter(
        context: Parameters<
          CompiledWriterStrategy["assembleCheckedSyncRecordWriter"]
        >[0],
      ): CheckedSyncWriter {
        if (calls++ === 0) {
          throw new Error("not yet");
        }
        return super.assembleCheckedSyncRecordWriter(context);
      }
    }
    const type = createType({
      type: "record",
      name: "R",
      fields: [{ name: "i", type: "int" }],
    }, { writerStrategy: new FailsOnce() });
    assertThrows(() => type.toSyncBuffer({ i: 1 }), Error, "not yet");
    assertEquals(
      new Uint8Array(type.toSyncBuffer({ i: 1 })),
      new Uint8Array([2]),
    );
    type.toSyncBuffer({ i: 1 });
    assertEquals(calls, 2);
  });
});

describe("a strategy without a prototype", () => {
  it("writes records", () => {
    const base = new CompiledWriterStrategy();
    const strategy: RecordWriterStrategy = Object.assign(Object.create(null), {
      compileFieldWriter: base.compileFieldWriter,
      compileSyncFieldWriter: base.compileSyncFieldWriter,
      assembleRecordWriter: base.assembleRecordWriter,
      assembleSyncRecordWriter: base.assembleSyncRecordWriter,
    });
    const type = createType({
      type: "record",
      name: "R",
      fields: [{ name: "i", type: "int" }],
    }, { writerStrategy: strategy });
    assertEquals(
      new Uint8Array(type.toSyncBuffer({ i: 1 })),
      new Uint8Array([2]),
    );
    assertThrows(() => type.toSyncBuffer({ i: "x" }), ValidationError);
  });
});
