import { abortAfter, untilAborted } from "./abort.ts";

/** The calls of an emitter that are not done yet, each with a way to stop it. */
export class PendingCalls {
  readonly #calls = new Set<AbortController>();
  readonly #timeout: number;
  #onEmpty: (() => void)[] = [];

  /**
   * Creates an empty collection.
   * @param timeout How many milliseconds a call can take, or Infinity.
   */
  constructor(timeout: number) {
    this.#timeout = timeout;
  }

  /** How many calls are not done yet. */
  get size(): number {
    return this.#calls.size;
  }

  /** Waits until there are no calls. */
  async waitUntilEmpty(): Promise<void> {
    if (this.#calls.size > 0) {
      await new Promise<void>((resolve) => this.#onEmpty.push(resolve));
    }
  }

  /**
   * Stops calls, which then fail with the reason.
   * @param reason The reason.
   * @param keep The signals of calls to leave alone. None by default.
   * @returns How many calls were stopped.
   */
  abort(reason: unknown, keep?: WeakSet<AbortSignal>): number {
    let stopped = 0;
    for (const call of this.#calls) {
      if (!keep?.has(call.signal)) {
        call.abort(reason);
        stopped++;
      }
    }
    return stopped;
  }

  /**
   * Runs a call.
   * @param callerSignal A signal of the caller that stops it, if there is one.
   * @param call The call. It gets a signal to stop what it does, but this already
   * fails when that is aborted.
   * @returns What the call returns.
   */
  async run<T>(
    callerSignal: AbortSignal | undefined,
    call: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    callerSignal?.throwIfAborted();
    const controller = new AbortController();
    const stop = () => controller.abort(callerSignal!.reason);
    callerSignal?.addEventListener("abort", stop);
    const stopTimer = abortAfter(
      controller,
      this.#timeout,
      () =>
        new DOMException(
          `The call took longer than ${this.#timeout} ms.`,
          "TimeoutError",
        ),
    );
    this.#calls.add(controller);
    try {
      return await untilAborted(call(controller.signal), controller.signal);
    } finally {
      this.#calls.delete(controller);
      stopTimer();
      callerSignal?.removeEventListener("abort", stop);
      if (this.#calls.size === 0) {
        this.#onEmpty.splice(0).forEach((resolve) => resolve());
      }
    }
  }
}
