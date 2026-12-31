import { assertEquals, assertInstanceOf, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { Buffer } from "node:buffer";
import process from "node:process";
import zlib from "node:zlib";
import { DeflateEncoder } from "../deflate_encoder.ts";

const text = new TextEncoder().encode("some text, some text, some text");

/** Makes the encoder find no `node:zlib`, as in a browser. */
const hideNodeZlib = () =>
  stub(process, "getBuiltinModule", () => undefined as never);

async function decompressWithStream(data: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([new Uint8Array(data)]).stream()
    .pipeThrough(new DecompressionStream("deflate-raw"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

const runtimes = [
  { name: "with node:zlib", setUp: () => undefined },
  { name: "without node:zlib", setUp: hideNodeZlib },
];

for (const { name, setUp } of runtimes) {
  describe(`DeflateEncoder ${name}`, () => {
    it("writes what a DecompressionStream reads", async () => {
      using _ = setUp();
      const compressed = await new DeflateEncoder().encode(text);
      assertEquals(await decompressWithStream(compressed), text);
    });

    it("writes what node:zlib reads", async () => {
      using _ = setUp();
      const compressed = await new DeflateEncoder().encode(text);
      assertEquals(new Uint8Array(zlib.inflateRawSync(compressed)), text);
    });

    it("writes an empty block", async () => {
      using _ = setUp();
      const compressed = await new DeflateEncoder().encode(new Uint8Array());
      assertEquals(await decompressWithStream(compressed), new Uint8Array());
    });

    it("compresses repeated bytes effectively", async () => {
      using _ = setUp();
      const data = new Uint8Array(100).fill(0xaa);
      const result = new DeflateEncoder().encode(data);
      assertInstanceOf(result, Promise);
      assertEquals((await result).length < data.length, true);
    });
  });
}

describe("DeflateEncoder", () => {
  it("returns a plain Uint8Array, whose slice() is a copy", async () => {
    const result = await new DeflateEncoder().encode(text);
    assertEquals(Buffer.isBuffer(result), false);
    result.slice().fill(0);
    assertEquals(new Uint8Array(zlib.inflateRawSync(result)), text);
  });

  it("needs node:zlib or a CompressionStream", async () => {
    using _ = hideNodeZlib();
    const original = globalThis.CompressionStream;
    delete (globalThis as { CompressionStream?: unknown }).CompressionStream;
    try {
      await assertRejects(
        () => new DeflateEncoder().encode(text),
        Error,
        "Deflate codec not supported",
      );
    } finally {
      globalThis.CompressionStream = original;
    }
  });

  it("passes on the errors of a CompressionStream", async () => {
    using _ = hideNodeZlib();
    const original = globalThis.CompressionStream;
    (globalThis as { CompressionStream: unknown }).CompressionStream = class {
      constructor() {
        throw new Error("Mock compression error");
      }
    };
    try {
      await assertRejects(
        () => new DeflateEncoder().encode(text),
        Error,
        "Mock compression error",
      );
    } finally {
      globalThis.CompressionStream = original;
    }
  });
});
