import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncListSource } from "../../internal/test/fixtures.ts";

const LOCKED = "This source is locked by another reader";

describe("SyncChunkSource", () => {
  it("can be locked by one reader at a time", () => {
    const source = new SyncListSource([]);
    const unlock = source.lock();
    assertThrows(() => source.lock(), Error, LOCKED);
    unlock();
    source.lock();
  });

  it("locks each source on its own", () => {
    new SyncListSource([]).lock();
    new SyncListSource([]).lock();
  });

  it("ignores a second unlock, even once another reader has the lock", () => {
    const source = new SyncListSource([]);
    const unlockFirst = source.lock();
    unlockFirst();
    const unlockSecond = source.lock();
    unlockFirst();
    assertThrows(() => source.lock(), Error, LOCKED);
    unlockSecond();
    source.lock();
  });
});
