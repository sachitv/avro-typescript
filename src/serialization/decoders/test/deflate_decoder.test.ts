import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertRejects,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { stub } from "@std/testing/mock";
import { Buffer } from "node:buffer";
import process from "node:process";
import zlib from "node:zlib";
import { DeflateDecoder } from "../deflate_decoder.ts";

const text = new TextEncoder().encode("some text, some text, some text");

/** Makes the decoder find no `node:zlib`, as in a browser. */
const hideNodeZlib = () =>
  stub(process, "getBuiltinModule", () => undefined as never);

async function compressWithStream(data: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([new Uint8Array(data)]).stream()
    .pipeThrough(new CompressionStream("deflate-raw"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

const runtimes = [
  { name: "with node:zlib", setUp: () => undefined },
  { name: "without node:zlib", setUp: hideNodeZlib },
];

for (const { name, setUp } of runtimes) {
  describe(`DeflateDecoder ${name}`, () => {
    it("reads what a CompressionStream wrote", async () => {
      using _ = setUp();
      const compressed = await compressWithStream(text);
      assertEquals(await new DeflateDecoder().decode(compressed), text);
    });

    it("reads what node:zlib wrote", async () => {
      using _ = setUp();
      const compressed = new Uint8Array(zlib.deflateRawSync(text));
      assertEquals(await new DeflateDecoder().decode(compressed), text);
    });

    it("reads a view of a larger buffer", async () => {
      using _ = setUp();
      const compressed = zlib.deflateRawSync(text);
      const larger = new Uint8Array(compressed.length + 10).fill(0xff);
      larger.set(compressed, 5);
      const view = larger.subarray(5, 5 + compressed.length);
      assertEquals(await new DeflateDecoder().decode(view), text);
    });

    it("is not affected by changes to its input while it runs", async () => {
      using _ = setUp();
      const compressed = new Uint8Array(zlib.deflateRawSync(text));
      const decoding = new DeflateDecoder().decode(compressed);
      // As the source's next reader may do once this one is closed.
      compressed.fill(0);
      assertEquals(await decoding, text);
    });

    for (
      const [problem, data] of [
        ["truncated", zlib.deflateRawSync(text).subarray(0, 5)],
        ["corrupt", new Uint8Array([0xff, 0xff, 0xff, 0xff])],
        ["empty", new Uint8Array()],
      ] as const
    ) {
      it(`rejects ${problem} data with a TypeError`, async () => {
        using _ = setUp();
        // Not thrown by the call itself, so a caller can handle it as a promise.
        const result = new DeflateDecoder().decode(data);
        assertInstanceOf(result, Promise);
        await assertRejects(() => result, TypeError);
      });
    }
  });
}

describe("DeflateDecoder", () => {
  it("gives the message of node:zlib, and its error as the cause", async () => {
    const error = await assertRejects(
      () => new DeflateDecoder().decode(new Uint8Array()),
      TypeError,
    );
    const cause = error.cause as Error & { code: string };
    assertEquals(cause.code, "Z_BUF_ERROR");
    assert(cause.message.length > 0);
    assertEquals(error.message, cause.message);
  });

  it("ignores bytes after the end of the data, as the sync reader does", async () => {
    const compressed = zlib.deflateRawSync(text);
    const data = new Uint8Array([...compressed, 1, 2, 3]);
    assertEquals(await new DeflateDecoder().decode(data), text);
  });

  it("returns a plain Uint8Array, whose slice() is a copy", async () => {
    const result = await new DeflateDecoder().decode(zlib.deflateRawSync(text));
    assertEquals(Buffer.isBuffer(result), false);
    result.slice().fill(0);
    assertEquals(result, text);
  });

  it("needs node:zlib or a DecompressionStream", async () => {
    using _ = hideNodeZlib();
    const original = globalThis.DecompressionStream;
    delete (globalThis as { DecompressionStream?: unknown })
      .DecompressionStream;
    try {
      await assertRejects(
        () => new DeflateDecoder().decode(text),
        Error,
        "Deflate codec not supported",
      );
    } finally {
      globalThis.DecompressionStream = original;
    }
  });
});
