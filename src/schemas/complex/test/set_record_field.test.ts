import { assertEquals } from "@std/assert";
import { afterEach, beforeEach, describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../../serialization/tap_sync.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import { IntType } from "../../primitive/int_type.ts";
import { setRecordField } from "../set_record_field.ts";
import { createRecord } from "./record_test_utils.ts";

describe("a record field named __proto__", () => {
  const original = Object.getOwnPropertyDescriptor(
    Object.prototype,
    "__proto__",
  );

  // Deno turns this setter off, so without it these tests would always pass.
  beforeEach(() => {
    Object.defineProperty(Object.prototype, "__proto__", {
      configurable: true,
      get() {
        return Object.getPrototypeOf(this);
      },
      set() {
        // The real one only accepts objects, and ignores other values.
      },
    });
  });

  afterEach(() => {
    if (original) {
      Object.defineProperty(Object.prototype, "__proto__", original);
    } else {
      delete (Object.prototype as Record<string, unknown>)["__proto__"];
    }
  });

  const proto = { name: "__proto__", type: new IntType() };
  const id = { name: "id", type: new IntType() };
  const writer = createRecord({ name: "Row", fields: [proto, id] });
  const reader = createRecord({ name: "Row", fields: [proto, id] });
  const oldWriter = createRecord({ name: "Row", fields: [id] });
  const defaultReader = createRecord({
    name: "Row",
    fields: [id, { ...proto, default: 5 }],
  });
  const row = Object.fromEntries([["__proto__", 7], ["id", 1]]);

  it("is lost by an assignment", () => {
    const record: Record<string, unknown> = {};
    record["__proto__"] = 7;
    assertEquals(Object.entries(record), []);
  });

  it("is kept by setRecordField", () => {
    const record: Record<string, unknown> = {};
    setRecordField(record, "__proto__", 7);
    assertEquals(Object.entries(record), [["__proto__", 7]]);
  });

  it("is kept by an async read into another schema", async () => {
    const tap = new ReadableTap(writer.toSyncBuffer(row));
    const value = await reader.createResolver(writer).read(tap);
    assertEquals(Object.entries(value as object), Object.entries(row));
  });

  it("is kept by a sync read into another schema", () => {
    const tap = new SyncReadableTap(writer.toSyncBuffer(row));
    const value = reader.createResolver(writer).readSync(tap);
    assertEquals(Object.entries(value as object), Object.entries(row));
  });

  it("gets its default in an async read", async () => {
    const tap = new ReadableTap(oldWriter.toSyncBuffer({ id: 1 }));
    const value = await defaultReader.createResolver(oldWriter).read(tap);
    assertEquals(Object.entries(value as object), [["id", 1], [
      "__proto__",
      5,
    ]]);
  });

  it("gets its default in a sync read", () => {
    const tap = new SyncReadableTap(oldWriter.toSyncBuffer({ id: 1 }));
    const value = defaultReader.createResolver(oldWriter).readSync(tap);
    assertEquals(Object.entries(value as object), [["id", 1], [
      "__proto__",
      5,
    ]]);
  });
});

describe("setRecordField", () => {
  it("sets a field with an ordinary name", () => {
    const record: Record<string, unknown> = {};
    setRecordField(record, "id", 1);
    assertEquals(record, { id: 1 });
  });
});
