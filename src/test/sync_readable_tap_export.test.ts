import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  createType,
  SyncReadableTap,
  type SyncReadableTapLike,
} from "../mod.ts";

describe("SyncReadableTap from mod.ts", () => {
  it("reads values that follow each other with readSync", () => {
    const type = createType({
      type: "record",
      name: "Row",
      fields: [{ name: "id", type: "int" }, { name: "label", type: "string" }],
    });
    const rows = [{ id: 1, label: "a" }, { id: 2, label: "b" }];
    const data = Uint8Array.from(
      rows.flatMap((row) => [...new Uint8Array(type.toSyncBuffer(row))]),
    );
    const tap: SyncReadableTapLike = new SyncReadableTap(data.buffer);
    assertEquals([type.readSync(tap), type.readSync(tap)], rows);
  });
});
