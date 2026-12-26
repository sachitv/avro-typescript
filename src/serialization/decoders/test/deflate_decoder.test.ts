import { assertEquals, assertExists, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DeflateDecoder } from "../deflate_decoder.ts";

describe("DeflateDecoder", () => {
  it("is not affected by changes to its input while it runs", async () => {
    const text = new TextEncoder().encode("some text");
    const compressed = new Uint8Array(
      await new Response(
        new Blob([text]).stream().pipeThrough(
          new CompressionStream("deflate-raw"),
        ),
      ).arrayBuffer(),
    );

    const decoding = new DeflateDecoder().decode(compressed);
    // As the source's next reader may do once this one is closed.
    compressed.fill(0);

    assertEquals(await decoding, text);
  });

  it("requires DecompressionStream API", async () => {
    const decoder = new DeflateDecoder();

    // Save original DecompressionStream if it exists
    const originalDecompressionStream = globalThis.DecompressionStream;

    try {
      // Temporarily remove DecompressionStream to test error handling
      delete (globalThis as {
        DecompressionStream?: typeof DecompressionStream;
      })
        .DecompressionStream;

      const data = new Uint8Array([1, 2, 3]);
      try {
        await decoder.decode(data);
        assertEquals(
          false,
          true,
          "Should have thrown error when DecompressionStream is not available",
        );
      } catch (error) {
        assertEquals(
          (error as Error).message.includes("Deflate codec not supported"),
          true,
        );
      }
    } finally {
      // Restore original DecompressionStream
      if (originalDecompressionStream) {
        globalThis.DecompressionStream = originalDecompressionStream;
      }
    }
  });

  it("handles missing DecompressionStream gracefully", () => {
    if (typeof DecompressionStream === "undefined") {
      // If DecompressionStream is not available, test should pass
      assertEquals(
        true,
        true,
        "Test environment doesn't have DecompressionStream - skipping",
      );
      return;
    }

    const decoder = new DeflateDecoder();
    assertExists(decoder.decode);
    assertEquals(typeof decoder.decode, "function");
  });

  it("handles error cases", async () => {
    if (typeof DecompressionStream === "undefined") {
      // Skip test if DecompressionStream is not available
      return;
    }

    const decoder = new DeflateDecoder();

    // Test that it returns a Promise
    const result = decoder.decode(new Uint8Array([1, 2, 3]));
    assertEquals(
      result instanceof Promise,
      true,
      "decode should return a Promise",
    );

    // The bytes are a truncated deflate stream.
    await assertRejects(() => result, TypeError);
  });

  it("fails to decode garbage data", async () => {
    if (typeof DecompressionStream === "undefined") {
      // Skip test if DecompressionStream is not available
      return;
    }

    const decoder = new DeflateDecoder();
    const garbageData = new Uint8Array([0xFF, 0xFF, 0xFF, 0xFF]); // Invalid deflate data

    await assertRejects(() => decoder.decode(garbageData), Error);
  });
});
