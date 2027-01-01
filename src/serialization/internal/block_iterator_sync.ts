import type { Block } from "./block_iterator.ts";

/**
 * Iterates over the values of all blocks. The synchronous counterpart of
 * `BlockIterator`.
 */
export class SyncBlockIterator implements IterableIterator<unknown> {
  readonly #nextBlock: () => Block | undefined;
  readonly #repeatsErrors: boolean;
  #block: Block | undefined;
  #isDone = false;
  #failure: { error: unknown } | undefined;

  /**
   * Makes an iterator over the values of all blocks.
   * @param nextBlock Reads the next block, or returns undefined at the end.
   * @param repeatsErrors Whether to throw the same error each time once reading
   * fails. Otherwise the iterator is done after an error, like a generator.
   */
  constructor(nextBlock: () => Block | undefined, repeatsErrors: boolean) {
    this.#nextBlock = nextBlock;
    this.#repeatsErrors = repeatsErrors;
  }

  /** Returns the next value. */
  next(): IteratorResult<unknown> {
    if (this.#failure) {
      throw this.#failure.error;
    }
    try {
      while (!this.#isDone) {
        if (this.#block && this.#block.left > 0) {
          return { value: this.#block.read(), done: false };
        }
        this.#block?.assertComplete();
        this.#block = this.#nextBlock();
        this.#isDone = this.#block === undefined;
      }
      return { value: undefined, done: true };
    } catch (error) {
      this.#fail(error);
      throw error;
    }
  }

  /** Ends the iteration. */
  return(value?: unknown): IteratorResult<unknown> {
    this.#end();
    return { value, done: true };
  }

  /** Like `return`, but then throws the error. */
  throw(error?: unknown): IteratorResult<unknown> {
    this.#end();
    throw error;
  }

  /** Returns this iterator, so that a loop can go on from where it is. */
  [Symbol.iterator](): this {
    return this;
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

// Generators inherit from this too. It has what the runtime offers for all
// iterators, such as `using`, `map()` and `take()`.
Object.setPrototypeOf(
  SyncBlockIterator.prototype,
  Object.getPrototypeOf(Object.getPrototypeOf((function* () {}).prototype)),
);
