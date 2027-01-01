import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { FakeTime } from "@std/testing/time";
import { abandon, abortAfter, untilAborted, withTimeLimit } from "../abort.ts";

const STOP = new Error("stop");

describe("untilAborted", () => {
  it("gives what the promise gives", async () => {
    const { signal } = new AbortController();
    assertEquals(await untilAborted(Promise.resolve(7), signal), 7);
    const failed = Promise.reject(new Error("failed"));
    await assertRejects(() => untilAborted(failed, signal), Error, "failed");
  });

  it("fails with the reason of the signal", async () => {
    const controller = new AbortController();
    const result = untilAborted(new Promise(() => {}), controller.signal);
    controller.abort(STOP);
    await assertRejects(() => result, Error, "stop");
  });

  it("fails if the signal is aborted already, and ignores the promise", async () => {
    const signal = AbortSignal.abort(STOP);
    for (const late of [Promise.resolve(7), Promise.reject(new Error("no"))]) {
      await assertRejects(() => untilAborted(late, signal), Error, "stop");
    }
  });

  it("leaves no listeners on the signal", async () => {
    const { signal } = new AbortController();
    let listeners = 0;
    const { addEventListener, removeEventListener } = signal;
    signal.addEventListener = (...args: unknown[]) => {
      listeners++;
      Reflect.apply(addEventListener, signal, args);
    };
    signal.removeEventListener = (...args: unknown[]) => {
      listeners--;
      Reflect.apply(removeEventListener, signal, args);
    };
    await untilAborted(Promise.resolve(), signal);
    await untilAborted(Promise.reject(STOP), signal).catch(() => {});
    assertEquals(listeners, 0);

    const aborted = AbortSignal.abort(STOP);
    aborted.addEventListener = () => listeners++;
    await untilAborted(new Promise(() => {}), aborted).catch(() => {});
    assertEquals(listeners, 0);
  });
});

describe("withTimeLimit", () => {
  const limit = <T>(promise: Promise<T>, delay: number) =>
    withTimeLimit(promise, delay, () => new Error("too late"));

  it("gives what the promise gives, and stops the timer", async () => {
    using time = new FakeTime();
    assertEquals(await limit(Promise.resolve(7), 10), 7);
    await assertRejects(() => limit(Promise.reject(STOP), 10), Error, "stop");
    assertEquals(time.next(), false);
  });

  it("fails after the time", async () => {
    using time = new FakeTime();
    const result = limit(new Promise(() => {}), 10);
    time.tick(10);
    await assertRejects(() => result, Error, "too late");
  });
});

describe("abortAfter", () => {
  it("aborts after the time, unless it is stopped", () => {
    using time = new FakeTime();
    const [late, stopped] = [new AbortController(), new AbortController()];
    abortAfter(late, 100, () => STOP);
    abortAfter(stopped, 100, () => STOP)();
    time.tick(99);
    assert(!late.signal.aborted);
    time.tick(1);
    assertEquals(late.signal.reason, STOP);
    assert(!stopped.signal.aborted);
  });

  it("never aborts after a time that is too long for a timer", async () => {
    for (const delay of [Infinity, 2 ** 31]) {
      const controller = new AbortController();
      const stop = abortAfter(controller, delay, () => STOP);
      await new Promise((resolve) => setTimeout(resolve, 5));
      assert(!controller.signal.aborted);
      stop();
    }
  });
});

describe("abandon", () => {
  it("tells both sides why, and ignores that they fail", async () => {
    const reasons: unknown[] = [];
    await abandon({
      readable: {
        cancel: (reason) => {
          reasons.push(reason);
          throw new Error("no");
        },
      },
      writable: {
        abort: (reason) => {
          reasons.push(reason);
          return Promise.reject(new Error("no"));
        },
      },
    }, STOP);
    assertEquals(reasons, [STOP, STOP]);
  });

  it("accepts sides that cannot be told", async () => {
    await abandon({ readable: {}, writable: {} }, STOP);
  });
});
