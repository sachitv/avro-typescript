import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import process from "node:process";
import zlib from "node:zlib";
import { findNodeZlib, findZlibInNode, getNodeZlib } from "../node_zlib.ts";
import { NODE, stubUserAgent } from "./user_agent.ts";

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

describe("findZlibInNode", () => {
  it("returns the zlib of Node", () => {
    using _ = stubUserAgent(NODE);
    assertEquals(findZlibInNode()?.inflateRawSync, zlib.inflateRawSync);
  });

  it("returns undefined in Node without it", () => {
    using _agent = stubUserAgent(NODE);
    using _lookUp = stub(process, "getBuiltinModule", () => undefined);
    assertEquals(findZlibInNode(), undefined);
  });

  it("returns undefined in other runtimes, also if they have it", () => {
    const browser =
      "Mozilla/5.0 (X11; Linux x86_64) Gecko/20100101 Firefox/140";
    for (
      const agent of ["Deno/2.9.10", "Bun/1.4.0", "Cloudflare-Workers", browser]
    ) {
      using _ = stubUserAgent(agent);
      assertEquals(findZlibInNode(), undefined);
    }
  });

  it("returns undefined when the runtime does not say what it is", () => {
    {
      using _ = stubUserAgent(undefined);
      assertEquals(findZlibInNode(), undefined);
    }
    const original = Object.getOwnPropertyDescriptor(globalThis, "navigator")!;
    delete (globalThis as { navigator?: unknown }).navigator;
    try {
      assertEquals(findZlibInNode(), undefined);
    } finally {
      Object.defineProperty(globalThis, "navigator", original);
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
