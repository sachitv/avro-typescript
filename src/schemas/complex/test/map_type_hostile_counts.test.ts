import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { IntType } from "../../primitive/int_type.ts";
import { MapType } from "../map_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";
import {
  SyncReadableTap,
  SyncWritableTap,
} from "../../../serialization/tap_sync.ts";

type Claim = [count: number, emptyValues: number | undefined];

class RecordingTap extends ReadableTap {
  claims: Claim[] = [];
  override claimItems(count: number, emptyValues?: number): void {
    this.claims.push([count, emptyValues]);
    super.claimItems(count, emptyValues);
  }
}

class RecordingSyncTap extends SyncReadableTap {
  claims: Claim[] = [];
  override claimItems(count: number, emptyValues?: number): void {
    this.claims.push([count, emptyValues]);
    super.claimItems(count, emptyValues);
  }
}

const mapType = new MapType({ values: new IntType() });
const EXPECTED = new Map([["a", 7], ["b", 8]]);

/** Encodes a two-entry map, as a normal block or a size-prefixed one. */
function encodeMap(sizePrefixed: boolean): ArrayBuffer {
  const buffer = new ArrayBuffer(32);
  const tap = new SyncWritableTap(buffer);
  if (sizePrefixed) {
    tap.writeInt(-2);
    tap.writeLong(6n); // "a" (2) + 7 (1) + "b" (2) + 8 (1)
  } else {
    tap.writeInt(2);
  }
  tap.writeString("a");
  tap.writeInt(7);
  tap.writeString("b");
  tap.writeInt(8);
  tap.writeInt(0);
  return buffer.slice(0, tap.getPos());
}

describe("MapType item claims", () => {
  it("claims the entry count when reading async", async () => {
    for (const sizePrefixed of [false, true]) {
      const data = encodeMap(sizePrefixed);
      const tap = new RecordingTap(data);
      assertEquals(await mapType.read(tap), EXPECTED);
      assertEquals(tap.claims, [[2, undefined]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims the entry count when reading sync", () => {
    for (const sizePrefixed of [false, true]) {
      const data = encodeMap(sizePrefixed);
      const tap = new RecordingSyncTap(data);
      assertEquals(mapType.readSync(tap), EXPECTED);
      assertEquals(tap.claims, [[2, 0]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims the entry count when skipping async", async () => {
    for (const sizePrefixed of [false, true]) {
      const data = encodeMap(sizePrefixed);
      const tap = new RecordingTap(data);
      await mapType.skip(tap);
      assertEquals(tap.claims, [[2, undefined]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims the entry count when skipping sync", () => {
    for (const sizePrefixed of [false, true]) {
      const data = encodeMap(sizePrefixed);
      const tap = new RecordingSyncTap(data);
      mapType.skipSync(tap);
      assertEquals(tap.claims, [[2, undefined]]);
      assertEquals(tap.getPos(), data.byteLength);
    }
  });

  it("claims the entry count when reading through a resolver", async () => {
    const resolver = mapType.createResolver(mapType);
    for (const sizePrefixed of [false, true]) {
      const data = encodeMap(sizePrefixed);
      const asyncTap = new RecordingTap(data);
      assertEquals(await resolver.read(asyncTap), EXPECTED);
      assertEquals(asyncTap.claims, [[2, undefined]]);
      const syncTap = new RecordingSyncTap(data);
      assertEquals(resolver.readSync(syncTap), EXPECTED);
      assertEquals(syncTap.claims, [[2, 0]]);
      assertEquals(syncTap.getPos(), data.byteLength);
    }
  });

  it("skips a size-prefixed block with an unsafe count", async () => {
    const count = 1n << 60n;
    const buffer = new ArrayBuffer(32);
    const writer = new SyncWritableTap(buffer);
    writer.writeLong(-count);
    writer.writeLong(0n); // block size
    writer.writeInt(0); // terminator
    const data = buffer.slice(0, writer.getPos());

    const asyncTap = new RecordingTap(data);
    await mapType.skip(asyncTap);
    assertEquals(asyncTap.claims, [[Number(count), undefined]]);
    assertEquals(asyncTap.getPos(), data.byteLength);

    const syncTap = new RecordingSyncTap(data);
    mapType.skipSync(syncTap);
    assertEquals(syncTap.claims, [[Number(count), undefined]]);
    assertEquals(syncTap.getPos(), data.byteLength);
  });
});
