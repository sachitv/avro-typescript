/** The values of one block of a file, which is in memory. */
export interface Block {
  /** How many values are still to be read. */
  readonly left: number;
  /** Reads the next value. */
  read(): unknown;
  /** Checks that the block ends after its last value. */
  assertComplete(): void;
}

/** Tells whether `await` would wait for `value`, and not just return it. */
function isThenable(value: unknown): value is PromiseLike<unknown> {
  return typeof (value as PromiseLike<unknown> | null | undefined)?.then ===
    "function";
}

/**
 * Iterates over the values of all blocks.
 *
 * It works like an async generator, but that takes several promises and turns of
 * the microtask queue for each value. This only waits between blocks: until a
 * block runs out, `next()` reads a value at once and returns a settled promise.
 */
export class BlockIterator implements AsyncIterableIterator<unknown> {
  readonly #nextBlock: () => Promise<Block | undefined>;
  readonly #repeatsErrors: boolean;
  #block: Block | undefined;
  #isDone = false;
  #failure: { error: unknown } | undefined;
  /** How many calls have not settled, and when the last of them does. */
  #pending = 0;
  #settled: Promise<void> = Promise.resolve();

  /**
   * Makes an iterator over the values of all blocks.
   * @param nextBlock Reads the next block, or returns undefined at the end.
   * @param repeatsErrors Whether to throw the same error each time once reading
   * fails. Otherwise the iterator is done after an error, like a generator.
   */
  constructor(
    nextBlock: () => Promise<Block | undefined>,
    repeatsErrors: boolean,
  ) {
    this.#nextBlock = nextBlock;
    this.#repeatsErrors = repeatsErrors;
  }

  /** Returns the next value. Calls may overlap. */
  next(): Promise<IteratorResult<unknown>> {
    const block = this.#block;
    // Calls that overlap take their turn, so that values stay in order.
    if (this.#pending > 0 || block === undefined || block.left === 0) {
      return this.#enqueue(() => this.#advance());
    }
    try {
      const value = block.read();
      return isThenable(value)
        ? this.#enqueue(() => this.#unwrap(value))
        : Promise.resolve({ value, done: false });
    } catch (error) {
      this.#fail(error);
      return Promise.reject(error);
    }
  }

  /** Ends the iteration, after the calls that are still waiting. */
  return(value?: unknown): Promise<IteratorResult<unknown>> {
    return this.#enqueue(async () => {
      this.#end();
      return { value: await value, done: true };
    });
  }

  /** Like `return`, but then throws the error. */
  throw(error?: unknown): Promise<IteratorResult<unknown>> {
    return this.#enqueue(() => {
      this.#end();
      return Promise.reject(error);
    });
  }

  /** Returns this iterator, so that a loop can go on from where it is. */
  [Symbol.asyncIterator](): this {
    return this;
  }

  /** Runs a call when all earlier ones have settled. */
  #enqueue(
    call: () => Promise<IteratorResult<unknown>>,
  ): Promise<IteratorResult<unknown>> {
    const result = this.#pending++ > 0 ? this.#settled.then(call) : call();
    const settle = () => {
      this.#pending--;
    };
    this.#settled = result.then(settle, settle);
    return result;
  }

  /** Reads the next value, going on to the next block when needed. */
  async #advance(): Promise<IteratorResult<unknown>> {
    if (this.#failure) {
      throw this.#failure.error;
    }
    try {
      while (!this.#isDone) {
        if (this.#block && this.#block.left > 0) {
          const value = this.#block.read();
          return isThenable(value)
            ? await this.#unwrap(value)
            : { value, done: false };
        }
        this.#block?.assertComplete();
        this.#block = await this.#nextBlock();
        this.#isDone = this.#block === undefined;
      }
      return { value: undefined, done: true };
    } catch (error) {
      this.#fail(error);
      throw error;
    }
  }

  /**
   * Waits for a value that is a promise, as a generator does. A logical type of
   * the caller's own can return one. If it is rejected, reading fails.
   */
  async #unwrap(
    promise: PromiseLike<unknown>,
  ): Promise<IteratorResult<unknown>> {
    try {
      return { value: await promise, done: false };
    } catch (error) {
      this.#fail(error);
      throw error;
    }
  }

  #end(): void {
    this.#block = undefined;
    this.#isDone = true;
  }

  #fail(error: unknown): void {
    this.#end();
    if (this.#repeatsErrors) {
      this.#failure = { error };
    }
  }
}

// Async generators inherit from this too. It has what the runtime offers for all
// async iterators, such as `await using`.
Object.setPrototypeOf(
  BlockIterator.prototype,
  Object.getPrototypeOf(
    Object.getPrototypeOf((async function* () {}).prototype),
  ),
);
