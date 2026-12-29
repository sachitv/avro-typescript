import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { DeflateDecoder } from "../../decoders/deflate_decoder.ts";
import { DeflateEncoderSync } from "../encoder_deflate_sync.ts";
import { SAMPLES } from "../../internal/test/deflate_samples.ts";

describe("DeflateEncoderSync", () => {
  for (const [name, data] of Object.entries(SAMPLES)) {
    it(`encodes ${name} so that the async decoder reads it`, async () => {
      const compressed = new DeflateEncoderSync().encode(data);
      assertEquals(await new DeflateDecoder().decode(compressed), data);
    });
  }
});
