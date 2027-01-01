import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { Block } from "../block_iterator.ts";
import { SyncBlockIterator } from "../block_iterator_sync.ts";
import { blockOf } from "./fixtures.ts";

function iterate(blocks: Block[], repeatsErrors = false) {
  return new SyncBlockIterator(() => blocks.shift(), repeatsErrors);
}

const DONE: IteratorResult<unknown> = { value: undefined, done: true };

describe("SyncBlockIterator", () => {
  it("goes over the values of all blocks, also after empty ones", () => {
    const blocks = [blockOf(), blockOf(1, 2), blockOf(), blockOf(3)];
    assertEquals([...iterate(blocks)], [1, 2, 3]);
  });

  it("reads a block only when it gets there, and checks the last one", () => {
    const events: string[] = [];
    const block = (name: string) => ({
      ...blockOf(),
      left: 0,
      assertComplete: () => events.push(`checked ${name}`),
    });
    const blocks = [block("a"), block("b")];
    const records = new SyncBlockIterator(() => {
      events.push("read");
      return blocks.shift();
    }, false);
    assertEquals(events, []);
    assertEquals(records.next(), DONE);
    assertEquals(events, ["read", "checked a", "read", "checked b", "read"]);
    // The end is final.
    assertEquals(records.next(), DONE);
    assertEquals(events.length, 5);
  });

  it("ends when it is told to", () => {
    const records = iterate([blockOf(1, 2)]);
    assertEquals(
      [records.next(), records.return(), records.next()],
      [{ value: 1, done: false }, DONE, DONE],
    );
  });

  it("can do what a generator can", () => {
    function* generator() {
      for (const value of [1, 2, 3]) {
        yield value;
      }
    }
    for (const make of [() => iterate([blockOf(1, 2, 3)]), generator]) {
      const returned = make();
      returned.next();
      assertEquals(returned.return(5 as never), { value: 5, done: true });
      assertEquals(returned.next(), DONE as IteratorResult<number>);
      const thrown = make();
      thrown.next();
      assertThrows(() => thrown.throw(new Error("stop")), Error, "stop");
      assertEquals(thrown.next(), DONE as IteratorResult<number>);
      const used = make() as Generator<number>;
      {
        using records = used;
        records.next();
      }
      assertEquals(used.next(), DONE as IteratorResult<number>);
      const mapped = (make() as Generator<number>).map((value) => value * 2);
      assertEquals(mapped.toArray(), [2, 4, 6]);
    }
  });

  it("is done after an error, or throws it each time", () => {
    const blocks = () => [blockOf(1, new Error("bad"), 2), blockOf(3)];
    const records = iterate(blocks());
    records.next();
    assertThrows(() => records.next(), Error, "bad");
    assertEquals(records.next(), DONE);
    const repeating = iterate(blocks(), true);
    repeating.next();
    assertThrows(() => repeating.next(), Error, "bad");
    assertThrows(() => repeating.next(), Error, "bad");
  });
});
