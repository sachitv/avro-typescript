import { assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { ListSource } from "../../internal/test/fixtures.ts";

const LOCKED = "This source is locked by another reader";

describe("ChunkSource", () => {
  it("can be locked by one reader at a time", () => {
    const source = new ListSource([]);
    const unlock = source.lock();
    assertThrows(() => source.lock(), Error, LOCKED);
    unlock();
    source.lock();
  });

  it("locks each source on its own", () => {
    new ListSource([]).lock();
    new ListSource([]).lock();
  });

  it("ignores a second unlock, even once another reader has the lock", () => {
    const source = new ListSource([]);
    const unlockFirst = source.lock();
    unlockFirst();
    const unlockSecond = source.lock();
    unlockFirst();
    assertThrows(() => source.lock(), Error, LOCKED);
    unlockSecond();
    source.lock();
  });
});
