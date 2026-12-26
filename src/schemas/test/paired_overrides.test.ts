import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DoubleType } from "../primitive/double_type.ts";
import { Type } from "../type.ts";
import type {
  ReadableTapLike,
  WritableTapLike,
} from "../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../serialization/tap_sync.ts";

/** Stores every value 1000 higher than it is. */
class OffsetType extends DoubleType {
  public override async read(tap: ReadableTapLike): Promise<number> {
    return await super.read(tap) - 1000;
  }
  public override readSync(tap: SyncReadableTapLike): number {
    return super.readSync(tap) - 1000;
  }
  public override async writeUnchecked(
    tap: WritableTapLike,
    value: number,
  ): Promise<void> {
    await super.writeUnchecked(tap, value + 1000);
  }
  public override writeSyncUnchecked(
    tap: SyncWritableTapLike,
    value: number,
  ): void {
    super.writeSyncUnchecked(tap, value + 1000);
  }
}

describe("overriding async and sync methods in pairs", () => {
  it("accepts a type that overrides both", async () => {
    const type = new OffsetType();
    const buffer = type.toSyncBuffer(5);
    assertEquals(new DoubleType().fromSyncBuffer(buffer), 1005);
    assertEquals(await type.toBuffer(5), buffer);
    assertEquals(await type.fromBuffer(buffer), 5);
  });

  it("accepts a subclass that inherits both", () => {
    class InheritingType extends OffsetType {}
    const type = new InheritingType();
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(5)), 5);
  });

  it("refuses a type that overrides only the async method", () => {
    class AsyncOnlyType extends DoubleType {
      public override async read(tap: ReadableTapLike): Promise<number> {
        return await super.read(tap) - 1000;
      }
    }
    assertThrows(
      () => new AsyncOnlyType(),
      TypeError,
      "AsyncOnlyType overrides read but not readSync.",
    );
    // Not only the first time.
    assertThrows(() => new AsyncOnlyType(), TypeError);
  });

  it("refuses a type that overrides only the sync method", () => {
    class SyncOnlyType extends DoubleType {
      public override writeSyncUnchecked(
        tap: SyncWritableTapLike,
        value: number,
      ): void {
        super.writeSyncUnchecked(tap, value + 1000);
      }
    }
    assertThrows(
      () => new SyncOnlyType(),
      TypeError,
      "SyncOnlyType overrides writeSyncUnchecked but not writeUnchecked.",
    );
  });

  it("refuses a subclass that changes only one of two inherited overrides", () => {
    class HalfChangedType extends OffsetType {
      public override readSync(tap: SyncReadableTapLike): number {
        return super.readSync(tap) * 2;
      }
    }
    assertThrows(
      () => new HalfChangedType(),
      TypeError,
      "HalfChangedType overrides readSync but not read.",
    );
  });

  it("names the class at fault, not the one being created", () => {
    class SkipOnlyType extends DoubleType {
      public override async skip(tap: ReadableTapLike): Promise<void> {
        await super.skip(tap);
      }
    }
    class InnocentType extends SkipOnlyType {}
    assertThrows(
      () => new InnocentType(),
      TypeError,
      "SkipOnlyType overrides skip but not skipSync.",
    );
  });

  it("refuses a one-sided class even if a subclass overrides both", () => {
    class AsyncOnlyType extends DoubleType {
      public override async read(tap: ReadableTapLike): Promise<number> {
        return await super.read(tap) - 1000;
      }
    }
    class CompleteType extends AsyncOnlyType {
      public override async read(tap: ReadableTapLike): Promise<number> {
        return await super.read(tap);
      }
      public override readSync(tap: SyncReadableTapLike): number {
        return super.readSync(tap);
      }
    }
    assertThrows(
      () => new CompleteType(),
      TypeError,
      "AsyncOnlyType overrides read but not readSync.",
    );
  });

  it("refuses a type that overrides only write", () => {
    class WriteOnlyType extends DoubleType {
      public override async write(
        tap: WritableTapLike,
        value: number,
      ): Promise<void> {
        await super.write(tap, value + 1000);
      }
    }
    assertThrows(
      () => new WriteOnlyType(),
      TypeError,
      "WriteOnlyType overrides write but not writeSync.",
    );
  });

  it("refuses a type that overrides only matchSync", () => {
    class MatchSyncOnlyType extends DoubleType {
      public override matchSync(
        tap1: SyncReadableTapLike,
        tap2: SyncReadableTapLike,
      ): number {
        return -super.matchSync(tap1, tap2);
      }
    }
    assertThrows(
      () => new MatchSyncOnlyType(),
      TypeError,
      "MatchSyncOnlyType overrides matchSync but not match.",
    );
  });

  it("has a readable error for a class without a name", () => {
    assertThrows(
      () =>
        new (class extends DoubleType {
          public override async skip(tap: ReadableTapLike): Promise<void> {
            await super.skip(tap);
          }
        })(),
      TypeError,
      "An anonymous class overrides skip but not skipSync.",
    );
  });

  it("ignores methods that untyped code left out altogether", () => {
    const UntypedType = class extends (Type as unknown as new () => object) {};
    assert(new UntypedType() instanceof Type);
  });
});
