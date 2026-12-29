import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DeflateEncoder } from "../../encoders/deflate_encoder.ts";
import { DeflateDecoderSync } from "../decoder_deflate_sync.ts";
import { SAMPLES } from "../../internal/test/deflate_samples.ts";

describe("DeflateDecoderSync", () => {
  for (const [name, data] of Object.entries(SAMPLES)) {
    it(`decodes what the async encoder makes from ${name}`, async () => {
      const compressed = await new DeflateEncoder().encode(data);
      assertEquals(new DeflateDecoderSync().decode(compressed), data);
    });
  }

  it("ignores bytes after the end of the compressed data", () => {
    // An empty final block, and two bytes more.
    const compressed = Uint8Array.of(3, 0, 255, 255);
    assertEquals(
      new DeflateDecoderSync().decode(compressed),
      new Uint8Array(0),
    );
  });

  it("throws for invalid data", () => {
    assertThrows(
      () => new DeflateDecoderSync().decode(Uint8Array.of(255)),
      Error,
      "Invalid deflate data",
    );
  });
});
