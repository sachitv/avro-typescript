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

  describe("with bytes after the final block", () => {
    // As Python's `zlib.compress(data)[2:-1]` makes it: the deflate data, and
    // three of the four bytes of the checksum of zlib.
    const compressed = fromHex("13cb48cdc9c9d751482c2bca1743620300655008");
    const plain = new TextEncoder().encode("\x16hello, avro\x16hello, avro");

    it("ignores them", async () => {
      assertEquals(await new DeflateDecoder().decode(compressed), plain);
    });

    const deflated = compressed.subarray(0, -3);
    for (const count of [1, 2, 3, 4, 20]) {
      it(`ignores ${count} of them`, async () => {
        const input = new Uint8Array(deflated.length + count).fill(255);
        input.set(deflated);

        assertEquals(await new DeflateDecoder().decode(input), plain);
      });
    }

    it("ignores a second deflate stream", async () => {
      const input = Uint8Array.of(...deflated, ...deflated);
      assertEquals(await new DeflateDecoder().decode(input), plain);
    });

    it("is not affected by changes to its input while it runs", async () => {
      const input = compressed.slice();
      const decoding = new DeflateDecoder().decode(input);
      input.fill(0);

      assertEquals(await decoding, plain);
    });

    it("reads only the bytes of a view of a larger buffer", async () => {
      const larger = new Uint8Array(compressed.length + 8).fill(255);
      larger.set(compressed, 4);

      assertEquals(
        await new DeflateDecoder().decode(
          larger.subarray(4, 4 + compressed.length),
        ),
        plain,
      );
    });
  });

  describe("still refuses", () => {
    // "hello" in a block that is not the final one.
    const notFinal = "000500faff68656c6c6f";
    const damaged: Record<string, string> = {
      "no data": "",
      "data that is cut": "13cb48cdc9c9",
      "data without a final block": notFinal,
      "data without a final block, ending between blocks":
        `${notFinal}000000ffff`,
      "a block type that does not exist": "0700",
      "a stored block with a wrong length": "010500000068656c6c6f",
      "data with the header of zlib": "789ccb48cdc9c90700062c0215",
    };

    for (const [name, hex] of Object.entries(damaged)) {
      it(name, async () => {
        await assertRejects(
          () => new DeflateDecoder().decode(fromHex(hex)),
          TypeError,
        );
      });
    }

    it("with the error of DecompressionStream", async () => {
      const cut = fromHex("13cb48cdc9c9");
      const expected = await assertRejects(
        () =>
          new Response(
            new Blob([cut.slice()]).stream().pipeThrough(
              new DecompressionStream("deflate-raw"),
            ),
          ).arrayBuffer(),
        TypeError,
      );

      await assertRejects(
        () => new DeflateDecoder().decode(cut),
        TypeError,
        expected.message,
      );
    });
  });
});

function fromHex(hex: string): Uint8Array {
  return Uint8Array.from(
    hex.match(/../g) ?? [],
    (pair) => parseInt(pair, 16),
  );
}
