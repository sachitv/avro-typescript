import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { MessageBuffer } from "../message_buffer.ts";

describe("MessageBuffer", () => {
  it("joins parts, and starts again after each message", () => {
    const buffer = new MessageBuffer();
    assertEquals(buffer.take(), new Uint8Array(0));
    const messages = [];
    for (const parts of [[[1, 2, 3], [4], [], [5, 6]], [[7]]]) {
      for (const part of parts) {
        buffer.append(Uint8Array.from(part));
      }
      assertEquals(buffer.size, parts.flat().length);
      messages.push(buffer.take());
      assertEquals(buffer.size, 0);
    }
    // The second has not changed the first.
    assertEquals(messages, [
      Uint8Array.of(1, 2, 3, 4, 5, 6),
      Uint8Array.of(7),
    ]);
  });

  it("copies the parts", () => {
    const buffer = new MessageBuffer();
    const part = Uint8Array.of(1);
    buffer.append(part);
    part[0] = 2;
    assertEquals(buffer.take(), Uint8Array.of(1));
  });
});
