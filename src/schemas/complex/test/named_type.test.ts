import { assert, assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";

import { TestTap as Tap } from "../../../serialization/test/test_tap.ts";
import type { WritableTapLike } from "../../../serialization/tap.ts";
import type {
  SyncReadableTapLike,
  SyncWritableTapLike,
} from "../../../serialization/tap_sync.ts";
import { EnumType } from "../enum_type.ts";
import { NamedType } from "../named_type.ts";
import { type ResolvedNames, resolveNames } from "../resolve_names.ts";
import type { JSONType } from "../../type.ts";
import { createType } from "../../../type/create_type.ts";
import { assertFalse } from "@std/assert";

class DummyNamedType extends NamedType<string> {
  constructor(
    params: ResolvedNames,
  ) {
    super(params);
  }

  // deno-lint-ignore require-await
  public override async toBuffer(_value: string): Promise<ArrayBuffer> {
    return new ArrayBuffer(0);
  }

  public override cloneFromValue(value: string): string {
    return value;
  }

  public override async write(
    _tap: WritableTapLike,
    _value: string,
  ): Promise<void> {}

  public override async writeUnchecked(
    _tap: WritableTapLike,
    _value: string,
  ): Promise<void> {
  }

  // deno-lint-ignore require-await
  public override async read(_tap: Tap): Promise<string> {
    return "";
  }

  public override async skip(_tap: Tap): Promise<void> {}

  public override check(
    _value: unknown,
    _errorHook?: unknown,
    _path?: string[],
  ): boolean {
    return true;
  }

  public override compare(_a: string, _b: string): number {
    return 0;
  }

  public override random(): string {
    return "";
  }

  public override toJSON(): JSONType {
    return "dummy";
  }

  // deno-lint-ignore require-await
  public override async match(_tap1: Tap, _tap2: Tap): Promise<number> {
    return 0;
  }

  public override toSyncBuffer(_value: string): ArrayBuffer {
    return new ArrayBuffer(0);
  }

  public override fromSyncBuffer(_buffer: ArrayBuffer): string {
    return "";
  }

  public override writeSync(
    _tap: SyncWritableTapLike,
    _value: string,
  ): void {}

  public override writeSyncUnchecked(
    _tap: SyncWritableTapLike,
    _value: string,
  ): void {}

  public override readSync(_tap: SyncReadableTapLike): string {
    return "";
  }

  public override skipSync(_tap: SyncReadableTapLike): void {}

  public override matchSync(
    _tap1: SyncReadableTapLike,
    _tap2: SyncReadableTapLike,
  ): number {
    return 0;
  }
}

describe("NamedType", () => {
  describe("name resolution", () => {
    it("resolves fully qualified name and namespace", () => {
      const params = {
        name: "Person",
        namespace: "com.example",
        aliases: ["LegacyPerson", "other.Alias"],
      };
      const resolved = resolveNames(params);
      const type = new DummyNamedType(resolved);

      assertEquals(type.getFullName(), resolved.fullName);
      assertEquals(type.getNamespace(), resolved.namespace);
      assertEquals(type.getAliases(), resolved.aliases);
      assert(type.matchesName("com.example.Person"));
      assert(type.matchesName("com.example.LegacyPerson"));
      assert(type.matchesName("other.Alias"));
    });
  });

  describe("match operations", () => {
    it("match should return 0", async () => {
      const params = {
        name: "Test",
        namespace: "test",
      };
      const resolved = resolveNames(params);
      const type = new DummyNamedType(resolved);

      const buf1 = await type.toBuffer("a");
      const buf2 = await type.toBuffer("b");

      assertEquals(await type.match(new Tap(buf1), new Tap(buf2)), 0);
    });
  });
});

describe("NamedType.matchesName with ignoreNamespaces", () => {
  const type = createType({
    type: "enum",
    name: "a.Kind",
    aliases: ["b.Old"],
    symbols: ["X"],
  }) as unknown as NamedType;

  it("compares full names by default", () => {
    assert(type.matchesName("a.Kind"));
    assert(type.matchesName("b.Old"));
    assertFalse(type.matchesName("c.Kind"));
    assertFalse(type.matchesName("Kind"));
    assertFalse(type.matchesName("c.Kind", false));
  });

  it("compares unqualified names and aliases when asked", () => {
    assert(type.matchesName("c.Kind", true));
    assert(type.matchesName("Kind", true));
    assert(type.matchesName("d.Old", true));
    assertFalse(type.matchesName("a.Other", true));
  });

  it("uses the names of a subclass", () => {
    const resolved = resolveNames({ name: "a.Kind" });
    class Aliased extends EnumType {
      override getAliases() {
        return [...super.getAliases(), "b.Old"];
      }
    }
    const aliased = new Aliased({ ...resolved, symbols: ["X"] });
    assert(aliased.matchesName("b.Old"));
    assert(aliased.matchesName("c.Old", true));
    const writer = new EnumType({
      ...resolveNames({ name: "b.Old" }),
      symbols: ["X"],
    });
    assertEquals(
      aliased.createResolver(writer).fromBytes(new Uint8Array([0])),
      "X",
    );
  });
});
