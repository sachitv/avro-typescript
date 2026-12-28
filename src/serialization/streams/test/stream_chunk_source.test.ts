import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { StreamChunkSource } from "../stream_chunk_source.ts";

describe("StreamChunkSource", () => {
  describe("constructor", () => {
    it("creates from ReadableStream", () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array([1, 2, 3]));
          controller.close();
        },
      });
      const buffer = new StreamChunkSource(stream);
      assert(buffer instanceof StreamChunkSource);
    });
  });

  describe("readNext", () => {
    it("reads chunks sequentially", async () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(new Uint8Array([1, 2, 3]));
          controller.enqueue(new Uint8Array([4, 5]));
          controller.close();
        },
      });
      const buffer = new StreamChunkSource(stream);

      const chunk1 = await buffer.readNext();
      assert(chunk1 !== undefined);
      assertEquals(chunk1, new Uint8Array([1, 2, 3]));

      const chunk2 = await buffer.readNext();
      assert(chunk2 !== undefined);
      assertEquals(chunk2, new Uint8Array([4, 5]));

      const chunk3 = await buffer.readNext();
      assertEquals(chunk3, undefined);

      await buffer.close();
    });

    it("handles empty stream", async () => {
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.close();
        },
      });
      const buffer = new StreamChunkSource(stream);

      const chunk = await buffer.readNext();
      assertEquals(chunk, undefined);

      await buffer.close();
    });

    it("refuses an undefined chunk instead of ending there", async () => {
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(new Uint8Array([1]));
          controller.enqueue(undefined);
          controller.enqueue(new Uint8Array([2]));
          controller.close();
        },
      });
      const source = new StreamChunkSource(stream);

      assertEquals(await source.readNext(), new Uint8Array([1]));
      await assertRejects(
        () => source.readNext(),
        TypeError,
        "Expected Uint8Array chunks, got undefined",
      );
      await source.close();
    });
  });
});
