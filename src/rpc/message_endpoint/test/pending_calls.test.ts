import { assertEquals, assertRejects, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { untilAborted } from "../abort.ts";
import { PendingCalls } from "../pending_calls.ts";

const wait = (signal: AbortSignal) =>
  untilAborted(new Promise<never>(() => {}), signal);

describe("PendingCalls", () => {
  it("counts the calls that are not done", async () => {
    const calls = new PendingCalls(Infinity);
    let finish = (_value: string) => {};
    const call = calls.run(
      undefined,
      () => new Promise<string>((resolve) => finish = resolve),
    );
    const failed = assertRejects(
      () => calls.run(undefined, () => Promise.reject(new Error("no"))),
      Error,
      "no",
    );
    assertEquals(calls.size, 2);
    await failed;
    assertEquals(calls.size, 1);
    finish("value");
    assertEquals(await call, "value");
    assertEquals(calls.size, 0);
  });

  it("waits until there are no calls", async () => {
    const calls = new PendingCalls(Infinity);
    await calls.waitUntilEmpty();
    const finish: (() => void)[] = [];
    const running = [0, 1].map((i) =>
      calls.run(undefined, () => new Promise<void>((done) => finish[i] = done))
    );
    let isEmpty = false;
    const waiting = [1, 2].map(() =>
      calls.waitUntilEmpty().then(() => isEmpty = true)
    );
    finish[1]();
    await running[1];
    assertEquals(isEmpty, false);
    finish[0]();
    await Promise.all(waiting);
    await running[0];
  });

  it("stops all calls", async () => {
    const calls = new PendingCalls(Infinity);
    const reason = new Error("stop");
    const failed = [1, 2].map(() =>
      assertRejects(() => calls.run(undefined, wait))
    );
    calls.abort(reason);
    for (const error of await Promise.all(failed)) {
      assertStrictEquals(error, reason);
    }
  });

  it("stops a call after the time limit", async () => {
    const error = await assertRejects(
      () => new PendingCalls(5).run(undefined, wait),
      DOMException,
      "5 ms",
    );
    assertEquals(error.name, "TimeoutError");
  });

  it("does not wait for a call that ignores the signal", async () => {
    const calls = new PendingCalls(Infinity);
    const failed = assertRejects(
      () => calls.run(undefined, () => new Promise(() => {})),
      Error,
      "stop",
    );
    calls.abort(new Error("stop"));
    await failed;
  });

  it("stops only the call of an aborted signal", async () => {
    const calls = new PendingCalls(Infinity);
    const controller = new AbortController();
    const reason = new Error("stop");
    const failed = assertRejects(() => calls.run(controller.signal, wait));
    const other = assertRejects(() => calls.run(undefined, wait));
    controller.abort(reason);
    assertStrictEquals(await failed, reason);
    assertEquals(calls.size, 1);
    calls.abort(reason);
    await other;

    let called = false;
    await assertRejects(() =>
      calls.run(controller.signal, () => {
        called = true;
        return Promise.resolve();
      })
    );
    assertEquals(called, false);
  });
});
