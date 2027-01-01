import { assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { MessageWriter } from "../message_writer.ts";
import { frameMessage } from "../wire_format/framing.ts";

describe("MessageWriter", () => {
  it("writes one message after the other", async () => {
    const log: unknown[] = [];
    const writer = new MessageWriter({
      write: async (chunk) => {
        log.push(chunk);
        await new Promise((resolve) => setTimeout(resolve));
        log.push("done");
      },
      close: () => Promise.resolve(),
    }, 2);
    const messages = [Uint8Array.of(1, 2, 3), Uint8Array.of(4)];
    await Promise.all(messages.map((message) => writer.write(message)));
    const [first, second] = messages.map((message) =>
      frameMessage(message, { frameSize: 2 })
    );
    assertEquals(log, [first, "done", second, "done"]);
  });

  it("limits the time of each message", async () => {
    const delays = [15, 15, 15, 60];
    const writer = new MessageWriter(
      {
        write: () =>
          new Promise((resolve) => setTimeout(resolve, delays.shift())),
        close: () => Promise.resolve(),
      },
      100,
      30,
    );
    const message = Uint8Array.of(1);
    // Together they take longer than one can.
    await Promise.all([1, 2, 3].map(() => writer.write(message)));
    await assertRejects(
      () => writer.write(message),
      Error,
      "did not take a message in time",
    );
    await new Promise((resolve) => setTimeout(resolve, 40));
  });

  it("writes nothing after a message that could not be written", async () => {
    let writes = 0;
    const writer = new MessageWriter({
      write: () => {
        writes++;
        return Promise.reject(new Error("broken pipe"));
      },
      close: () => Promise.resolve(),
    }, 100);
    for (let i = 0; i < 2; i++) {
      await assertRejects(
        () => writer.write(Uint8Array.of(1)),
        Error,
        "broken pipe",
      );
    }
    assertEquals(writes, 1);
  });
});
