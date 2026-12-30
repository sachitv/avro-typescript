import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DeflateEncoder } from "../../encoders/deflate_encoder.ts";
import { DeflateDecoderSync } from "../decoder_deflate_sync.ts";

const TEXT = new TextEncoder().encode("hello, avro ".repeat(10_000));

describe("DeflateDecoderSync", () => {
  it("decodes what the async encoder makes", async () => {
    const compressed = await new DeflateEncoder().encode(TEXT);
    assertEquals(new DeflateDecoderSync().decode(compressed), TEXT);
  });

  it("decodes empty data", async () => {
    const compressed = await new DeflateEncoder().encode(new Uint8Array(0));
    assertEquals(
      new DeflateDecoderSync().decode(compressed),
      new Uint8Array(0),
    );
  });

  it("returns a plain Uint8Array", async () => {
    const compressed = await new DeflateEncoder().encode(TEXT);
    const decoded = new DeflateDecoderSync().decode(compressed);
    assertEquals(decoded.constructor, Uint8Array);
  });

  it("ignores bytes after the end of the compressed data", () => {
    // An empty final block, and two bytes more.
    const compressed = Uint8Array.of(3, 0, 255, 255);
    assertEquals(
      new DeflateDecoderSync().decode(compressed),
      new Uint8Array(0),
    );
  });

  it("throws for data that ends early", async () => {
    const compressed = await new DeflateEncoder().encode(TEXT);
    assertThrows(
      () => new DeflateDecoderSync().decode(compressed.subarray(0, -1)),
      Error,
    );
  });

  it("throws for invalid data", () => {
    assertThrows(
      () => new DeflateDecoderSync().decode(Uint8Array.of(255)),
      Error,
    );
  });
});
