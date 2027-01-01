import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import process from "node:process";
import zlib from "node:zlib";
import { findNodeZlib, getNodeZlib } from "../node_zlib.ts";

describe("findNodeZlib", () => {
  it("returns the zlib of the runtime", () => {
    assertEquals(findNodeZlib()?.inflateRawSync, zlib.inflateRawSync);
  });

  it("returns undefined in a runtime without it", () => {
    using _ = stub(process, "getBuiltinModule", () => undefined);
    assertEquals(findNodeZlib(), undefined);
  });

  it("returns undefined for a stand-in that cannot do the work", () => {
    const [deflateSync, deflateRawSync] = [() => {}, () => {}];
    const [inflateSync, inflateRawSync] = [() => {}, () => {}];
    for (
      const lookUp of [
        () => ({}),
        () => ({ deflateSync, inflateSync, inflateRawSync }),
        () => ({ inflateSync, deflateSync, deflateRawSync }),
        () => {
          throw new Error("not implemented");
        },
      ]
    ) {
      using _ = stub(process, "getBuiltinModule", lookUp as () => never);
      assertEquals(findNodeZlib(), undefined);
    }
  });
});

describe("getNodeZlib", () => {
  it("returns the zlib of the runtime", () => {
    assertEquals(getNodeZlib().inflateRawSync, zlib.inflateRawSync);
  });

  it("says what to do in a runtime without it", () => {
    using _ = stub(process, "getBuiltinModule", () => undefined);
    assertThrows(
      () => getNodeZlib(),
      Error,
      'This runtime has no synchronous "deflate". Use the asynchronous reader or writer',
    );
  });
});
