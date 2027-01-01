import type {
  BinaryReadable,
  BinaryWritable,
} from "../protocol/transports/transport_helpers.ts";

/** The longest delay that a timer can have. A longer one would fire at once. */
const MAX_DELAY = 2 ** 31 - 1;

/**
 * Waits for a promise, but not longer than until a signal is aborted.
 * @param promise What to wait for.
 * @param signal The signal.
 * @returns The value of the promise.
 * @throws The reason of the signal when it is aborted first.
 */
export function untilAborted<T>(
  promise: Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const stop = () => reject(signal.reason);
    if (signal.aborted) {
      stop();
      // Nobody is interested in this any more, also if it fails.
      promise.catch(() => {});
      return;
    }
    signal.addEventListener("abort", stop, { once: true });
    promise.then(resolve, reject).finally(() =>
      signal.removeEventListener("abort", stop)
    );
  });
}

/**
 * Aborts a controller after some time.
 * @param controller The controller.
 * @param delay The time in milliseconds. Infinity, or anything else that is too
 * long for a timer, means never.
 * @param createReason Makes the reason to abort it with.
 * @returns A function that stops the timer.
 */
export function abortAfter(
  controller: AbortController,
  delay: number,
  createReason: () => unknown,
): () => void {
  if (delay > MAX_DELAY) {
    return () => {};
  }
  const timer = setTimeout(() => controller.abort(createReason()), delay);
  return () => clearTimeout(timer);
}

/**
 * Waits for a promise, but not longer than some time.
 * @param promise What to wait for.
 * @param delay The time in milliseconds, like that of `abortAfter`.
 * @param createReason Makes the error for when the time is over.
 * @returns The value of the promise.
 */
export async function withTimeLimit<T>(
  promise: Promise<T>,
  delay: number,
  createReason: () => unknown,
): Promise<T> {
  const controller = new AbortController();
  const stopTimer = abortAfter(controller, delay, createReason);
  try {
    return await untilAborted(promise, controller.signal);
  } finally {
    stopTimer();
  }
}

/**
 * Tells both sides of a transport that they are no longer needed. Ignores their
 * errors, as there already is a reason why this is done.
 * @param duplex The transport.
 * @param reason Why it is not needed.
 */
export async function abandon(
  { readable, writable }: {
    readable: Pick<BinaryReadable, "cancel">;
    writable: Pick<BinaryWritable, "abort">;
  },
  reason: unknown,
): Promise<void> {
  await Promise.allSettled([
    (async () => await readable.cancel?.(reason))(),
    (async () => await writable.abort?.(reason))(),
  ]);
}
