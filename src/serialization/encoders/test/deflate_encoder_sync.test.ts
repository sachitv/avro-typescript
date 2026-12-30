import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DeflateDecoder } from "../../decoders/deflate_decoder.ts";
import { DeflateEncoderSync } from "../encoder_deflate_sync.ts";

const TEXT = new TextEncoder().encode("hello, avro ".repeat(10_000));

describe("DeflateEncoderSync", () => {
  it("encodes data that the async decoder reads", async () => {
    const compressed = new DeflateEncoderSync().encode(TEXT);
    assertEquals(await new DeflateDecoder().decode(compressed), TEXT);
  });

  it("encodes empty data", async () => {
    const compressed = new DeflateEncoderSync().encode(new Uint8Array(0));
    assertEquals(
      await new DeflateDecoder().decode(compressed),
      new Uint8Array(0),
    );
  });

  it("returns a plain Uint8Array", () => {
    const compressed = new DeflateEncoderSync().encode(TEXT);
    assertEquals(compressed.constructor, Uint8Array);
  });
});
