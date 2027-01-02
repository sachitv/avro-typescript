import {
  assertEquals,
  assertNotStrictEquals,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { SyncReadableTap } from "../../../serialization/tap_sync.ts";
import { IntType } from "../../primitive/int_type.ts";
import type { FieldMapping, RecordResolver } from "../record_resolver.ts";
import {
  createResolverCache,
  RecordResolverCache,
} from "../record_resolver_cache.ts";
import { RecordType } from "../record_type.ts";
import { resolveNames } from "../resolve_names.ts";

function record(name: string): RecordType {
  return new RecordType({
    ...resolveNames({ name }),
    fields: [{ name: "id", type: new IntType() }],
  });
}

/** Asks for the resolver of a pair, with no fields mapped by default. */
function get(
  cache: RecordResolverCache,
  reader: RecordType,
  writer: RecordType,
  mapFields: (mappings: FieldMapping[]) => void = () => {},
): RecordResolver {
  return cache.getOrCreate(reader, writer, reader.getFields(), mapFields);
}

/** Asks for the resolver of a pair whose fields do not fit. */
function fail(
  cache: RecordResolverCache,
  reader: RecordType,
  writer: RecordType,
  before: () => void = () => {},
): void {
  assertThrows(
    () =>
      get(cache, reader, writer, () => {
        before();
        throw new Error("does not fit");
      }),
    Error,
    "does not fit",
  );
}

describe("RecordResolverCache", () => {
  const a = record("A");
  const b = record("B");
  const c = record("C");

  it("makes a resolver that uses the mappings", () => {
    const resolver = get(new RecordResolverCache(), a, b, (mappings) => {
      mappings.push({ readerIndex: 0, writerField: b.getFields()[0] });
    });
    const tap = new SyncReadableTap(b.toSyncBuffer({ id: 7 }));
    assertEquals(resolver.readSync(tap), { id: 7 });
  });

  it("returns the same resolver for the same pair", () => {
    const cache = new RecordResolverCache();
    assertStrictEquals(get(cache, a, b), get(cache, a, b));
  });

  it("returns the same resolver while its fields are being mapped", () => {
    const cache = new RecordResolverCache();
    let inner: RecordResolver | undefined;
    const outer = get(cache, a, b, () => {
      inner = get(cache, a, b);
    });
    assertStrictEquals(inner, outer);
  });

  it("keeps apart two writers of one reader", () => {
    const cache = new RecordResolverCache();
    assertNotStrictEquals(get(cache, a, b), get(cache, a, c));
  });

  it("keeps apart two readers of one writer", () => {
    const cache = new RecordResolverCache();
    assertNotStrictEquals(get(cache, a, c), get(cache, b, c));
  });

  it("shares nothing with another cache", () => {
    assertNotStrictEquals(
      get(new RecordResolverCache(), a, b),
      get(new RecordResolverCache(), a, b),
    );
  });

  it("throws the same error for a pair that failed, without mapping it", () => {
    const cache = new RecordResolverCache();
    fail(cache, a, b);
    assertThrows(
      () =>
        get(cache, a, b, () => {
          throw new Error("mapped again");
        }),
      Error,
      "does not fit",
    );
  });

  it("makes a pair again after it ran out of stack", () => {
    const cache = new RecordResolverCache();
    const overflow = new RangeError("Maximum call stack size exceeded");
    assertThrows(
      () =>
        get(cache, a, b, () => {
          throw overflow;
        }),
      RangeError,
    );
    let mapped = false;
    get(cache, a, b, () => {
      mapped = true;
    });
    assertEquals(mapped, true);
  });

  it("forgets pairs that were added while a failed one was mapped", () => {
    const cache = new RecordResolverCache();
    let inner: RecordResolver | undefined;
    fail(cache, a, b, () => {
      inner = get(cache, b, c);
    });
    assertNotStrictEquals(get(cache, b, c), inner);
  });

  it("keeps pairs that were added before a failed one", () => {
    const cache = new RecordResolverCache();
    const earlier = get(cache, b, c);
    fail(cache, a, b);
    assertStrictEquals(get(cache, b, c), earlier);
  });
});

describe("RecordResolverCache options", () => {
  it("does not ignore namespaces by default", () => {
    assertEquals(new RecordResolverCache().ignoreNamespaces, false);
    assertEquals(new RecordResolverCache({}).ignoreNamespaces, false);
  });

  it("keeps ignoreNamespaces", () => {
    assertEquals(
      new RecordResolverCache({ ignoreNamespaces: true }).ignoreNamespaces,
      true,
    );
    assertEquals(
      new RecordResolverCache({ ignoreNamespaces: false }).ignoreNamespaces,
      false,
    );
  });

  it("does not let ignoreNamespaces change", () => {
    const cache = new RecordResolverCache({ ignoreNamespaces: true });
    assertEquals(Reflect.set(cache, "ignoreNamespaces", false), false);
    assertEquals(cache.ignoreNamespaces, true);
  });

  it("does not prefer the same type by default", () => {
    assertEquals(new RecordResolverCache().preferSameType, false);
    assertEquals(
      new RecordResolverCache({ ignoreNamespaces: true }).preferSameType,
      false,
    );
  });

  it("keeps preferSameType", () => {
    const cache = new RecordResolverCache({ preferSameType: true });
    assertEquals(cache.preferSameType, true);
    assertEquals(cache.ignoreNamespaces, false);
    assertEquals(Reflect.set(cache, "preferSameType", false), false);
    assertEquals(cache.preferSameType, true);
  });

  it("is only made for a file reader when an option is on", () => {
    for (
      const options of [
        undefined,
        {},
        { ignoreNamespaces: false, preferSameType: false },
      ]
    ) {
      assertEquals(createResolverCache(options), undefined);
    }
    const names = createResolverCache({ ignoreNamespaces: true });
    assertEquals(names?.ignoreNamespaces, true);
    assertEquals(names?.preferSameType, false);
    const types = createResolverCache({ preferSameType: true });
    assertEquals(types?.ignoreNamespaces, false);
    assertEquals(types?.preferSameType, true);
  });
});
