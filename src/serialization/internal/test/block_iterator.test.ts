import { assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { type Block, BlockIterator } from "../block_iterator.ts";
import { blockOf } from "./fixtures.ts";

function iterate(blocks: Block[], repeatsErrors = false): BlockIterator {
  return new BlockIterator(async () => {
    // Long enough for overlapping calls to pass each other, if they could.
    await new Promise((resolve) => setTimeout(resolve));
    return blocks.shift();
  }, repeatsErrors);
}

const DONE = { value: undefined, done: true };

describe("BlockIterator", () => {
  it("goes over the values of all blocks, also after empty ones", async () => {
    const blocks = [blockOf(), blockOf(1, 2), blockOf(), blockOf(3)];
    assertEquals(await Array.fromAsync(iterate(blocks)), [1, 2, 3]);
  });

  it("gives overlapping calls their values in order", async () => {
    const records = iterate([blockOf(1, 2), blockOf(3)]);
    const results = await Promise.all(
      Array.from({ length: 5 }, () => records.next()),
    );
    assertEquals(results.map(({ value }) => value), [
      1,
      2,
      3,
      undefined,
      undefined,
    ]);
    assertEquals(results.map(({ done }) => done), [
      false,
      false,
      false,
      true,
      true,
    ]);
  });

  it("reads ahead of a call that waits, but only in turn", async () => {
    const records = iterate([blockOf(1), blockOf(2, 3)]);
    assertEquals((await records.next()).value, 1);
    const waiting = records.next();
    // Made once the next block has been read, but before `waiting` settles.
    const [second, third] = await Promise.all([waiting, records.next()]);
    assertEquals([second.value, third.value], [2, 3]);
  });

  it("does not let a new call overtake one that waits", async () => {
    // Once the block has been read, `second` is still waiting for a few turns
    // of the microtask queue. The new call is made at each of those.
    for (let turns = 0; turns < 20; turns++) {
      const blocks = [blockOf(1, 2, 3)];
      let third: Promise<IteratorResult<unknown>> | undefined;
      const records = new BlockIterator(async () => {
        await new Promise((resolve) => setTimeout(resolve));
        (async () => {
          for (let i = 0; i < turns; i++) {
            await undefined;
          }
          third = records.next();
        })();
        return blocks.shift();
      }, false);
      const results = await Promise.all([records.next(), records.next()]);
      await new Promise((resolve) => setTimeout(resolve));
      results.push(await third!);
      assertEquals(results.map(({ value }) => value), [1, 2, 3]);
    }
  });

  it("waits for values that are promises, in turn", async () => {
    const later = (value: unknown) =>
      new Promise((resolve) => setTimeout(() => resolve(value)));
    const thenable = { then: (resolve: (v: number) => void) => resolve(4) };
    // Both the first value of a block and those after it.
    const blocks = [blockOf(later(1), later(2), 3), blockOf(thenable, 5)];
    const records = iterate(blocks);
    assertEquals(await records.next(), { value: 1, done: false });
    const results = await Promise.all(
      Array.from({ length: 4 }, () => records.next()),
    );
    assertEquals(results.map(({ value }) => value), [2, 3, 4, 5]);
    assertEquals(await records.next(), DONE);
  });

  it("fails when a value is a promise that is rejected", async () => {
    const error = new Error("rejected");
    for (const before of [[], [1]]) {
      for (const repeatsErrors of [false, true]) {
        // A new promise each time, as one that nothing waits for is an error.
        const rejected = {
          then: (_: unknown, no: (e: Error) => void) => no(error),
        };
        const records = iterate(
          [blockOf(...before, rejected, 2)],
          repeatsErrors,
        );
        for (const value of before) {
          assertEquals((await records.next()).value, value);
        }
        assertEquals(await assertRejects(() => records.next()), error);
        if (repeatsErrors) {
          assertEquals(await assertRejects(() => records.next()), error);
        } else {
          assertEquals(await records.next(), DONE);
        }
      }
    }
  });

  it("ends when it is told to, after the calls that are waiting", async () => {
    const records = iterate([blockOf(1, 2)]);
    const results = await Promise.all([
      records.next(),
      records.return(),
      records.next(),
    ]);
    assertEquals(results, [{ value: 1, done: false }, DONE, DONE]);
  });

  it("can do what a generator can", async () => {
    const values = () => [blockOf(1, 2, 3)];
    async function* generator() {
      for (const value of [1, 2, 3]) {
        yield value;
      }
    }
    for (const make of [() => iterate(values()), generator]) {
      const returned = make();
      await returned.next();
      assertEquals(await returned.return(5 as never), { value: 5, done: true });
      assertEquals(await returned.next(), DONE);
      const thrown = make();
      await thrown.next();
      await assertRejects(() => thrown.throw(new Error("stop")), Error, "stop");
      assertEquals(await thrown.next(), DONE);
      const used = make() as AsyncGenerator<unknown>;
      {
        await using records = used;
        await records.next();
      }
      assertEquals(await used.next(), DONE);
    }
  });

  it("is done after an error, or throws it each time", async () => {
    const blocks = () => [blockOf(1, new Error("bad"), 2), blockOf(3)];
    for (const first of [true, false]) {
      const values = first ? [new Error("bad"), 2] : [1, new Error("bad"), 2];
      const records = iterate([blockOf(...values)]);
      if (!first) {
        await records.next();
      }
      await assertRejects(() => records.next(), Error, "bad");
      assertEquals(await records.next(), DONE);
    }
    const repeating = iterate(blocks(), true);
    await repeating.next();
    await assertRejects(() => repeating.next(), Error, "bad");
    await assertRejects(() => repeating.next(), Error, "bad");
  });
});
