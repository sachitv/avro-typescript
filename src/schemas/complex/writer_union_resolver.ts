import type { ReadableTapLike } from "../../serialization/tap.ts";
import type { SyncReadableTapLike } from "../../serialization/tap_sync.ts";
import { Resolver } from "../resolver.ts";
import type { Type } from "../type.ts";
import type { RecordResolverCache } from "./record_resolver_cache.ts";

/** A union type, as far as this needs to know it. */
export interface WriterUnion extends Type {
  /** Returns the branches, in the order of their index in the data. */
  getTypes(): Type[];
}

/**
 * Checks if a type is a union without importing it, as union types depend on
 * the modules that use this.
 */
export function isWriterUnion(type: Type): type is WriterUnion {
  return "__AVRO_UNION_TYPE__" in type.constructor;
}

/**
 * Creates a resolver for data that was written with a union.
 *
 * As the specification says, only the branch that a value was written with has
 * to match the reader's type: "If the reader's schema matches the selected
 * writer's schema, it is recursively resolved against it. If they do not match,
 * an error is signalled." So a branch that does not match is an error for the
 * values that use it, and not for the others.
 *
 * @param reader The type to read into, which can be a union itself.
 * @param writer The union the data was written with.
 * @param resolvers The resolvers made so far, when this is part of another one.
 * @throws Error when no branch matches, as no value could be read then.
 */
export function createWriterUnionResolver<T>(
  reader: Type<T>,
  writer: WriterUnion,
  resolvers?: RecordResolverCache,
): Resolver<T> {
  const branches = writer.getTypes().map((type) => {
    try {
      return reader.createResolver(type, resolvers) as Resolver<T>;
    } catch (error) {
      if (error instanceof RangeError) {
        // Ran out of stack, which says nothing about the branch.
        throw error;
      }
      return new UnmatchedBranch(error as Error);
    }
  });
  const unmatched = branches.filter((branch) =>
    branch instanceof UnmatchedBranch
  );
  if (unmatched.length === branches.length) {
    throw new Error(
      "Schema evolution not supported: no branch of the writer's union matches the reader's type.",
      { cause: new AggregateError(unmatched.map(({ cause }) => cause)) },
    );
  }
  return new WriterUnionResolver(reader, branches);
}

/** A branch of the writer's union that the reader's type cannot read. */
class UnmatchedBranch {
  /** Why it cannot. */
  readonly cause: Error;

  constructor(cause: Error) {
    this.cause = cause;
  }
}

class WriterUnionResolver<T> extends Resolver<T> {
  readonly #branches: (Resolver<T> | UnmatchedBranch)[];

  constructor(
    reader: Type<T>,
    branches: (Resolver<T> | UnmatchedBranch)[],
  ) {
    super(reader);
    this.#branches = branches;
  }

  public override async read(tap: ReadableTapLike): Promise<T> {
    return await this.#getResolver(await tap.readInt()).read(tap);
  }

  public override readSync(tap: SyncReadableTapLike): T {
    return this.#getResolver(tap.readInt()).readSync(tap);
  }

  /** Returns the resolver for the branch that a value was written with. */
  #getResolver(index: number): Resolver<T> {
    const branch = this.#branches[index];
    if (!branch) {
      throw new Error(`Invalid union index: ${index}`);
    }
    if (branch instanceof UnmatchedBranch) {
      throw new Error(
        `Cannot read a value of branch ${index} of the writer's union: it does not match the reader's type. ${branch.cause.message}`,
        { cause: branch.cause },
      );
    }
    return branch;
  }
}
