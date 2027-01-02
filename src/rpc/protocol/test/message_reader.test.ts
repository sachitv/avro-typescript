import { assertEquals, assertRejects, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { MessageReader } from "../message_reader.ts";
import { frameMessage } from "../wire_format/framing.ts";

/** Gives the chunks, and after that what `rest` returns. */
function createReadable(
  chunks: Uint8Array[],
  rest: () => Promise<null> = () => Promise.resolve(null),
) {
  return {
    read: () => chunks.length ? Promise.resolve(chunks.shift()!) : rest(),
  };
}

const never = () => new Promise<null>(() => {});
const message = (...bytes: number[]) => Uint8Array.from(bytes);
const join = (...parts: Uint8Array[]) =>
  Uint8Array.from(parts.flatMap((part) => [...part]));

describe("MessageReader", () => {
  it("reads messages, however they are split into chunks", async () => {
    const data = join(
      frameMessage(message(1, 2, 3), { frameSize: 2 }),
      frameMessage(message(4)),
    );
    for (let size = 1; size <= data.length; size++) {
      const chunks = [];
      for (let i = 0; i < data.length; i += size) {
        chunks.push(data.slice(i, i + size));
      }
      const reader = new MessageReader(createReadable(chunks));
      assertEquals(await reader.next(), { payload: message(1, 2, 3) });
      assertEquals(await reader.next(), { payload: message(4) });
      assertEquals(await reader.next(), null);
    }
  });

  it("fails when the connection ends in the middle of a message", async () => {
    const framed = frameMessage(message(1, 2, 3));
    for (let size = 1; size < framed.length; size++) {
      const reader = new MessageReader(
        createReadable([framed.slice(0, size)]),
      );
      await assertRejects(
        () => reader.next(),
        Error,
        "ended in the middle of a message",
      );
    }
  });

  it("limits the size of each message, not of all", async () => {
    const framed = frameMessage(new Uint8Array(20));
    const reader = new MessageReader(
      createReadable([join(framed, framed), frameMessage(new Uint8Array(21))]),
      { maxSize: 20 },
    );
    await reader.next();
    await reader.next();
    await assertRejects(
      () => reader.next(),
      Error,
      "message too large: 21 bytes (max: 20)",
    );
  });

  it("does not count the framing, however the message is split", async () => {
    const framed = frameMessage(new Uint8Array(20), { frameSize: 7 });
    for (let i = 1; i < framed.length; i++) {
      const chunks = [framed.slice(0, i), framed.slice(i)];
      const reader = new MessageReader(createReadable(chunks), { maxSize: 20 });
      assertEquals((await reader.next())?.payload.length, 20);
    }
  });

  it("does not wait for the end of a message that is too large", async () => {
    const reader = new MessageReader(
      createReadable([frameMessage(new Uint8Array(100)).slice(0, 60)], never),
      { maxSize: 20 },
    );
    await assertRejects(() => reader.next(), Error, "message too large");
  });

  it("only limits the time of a message that has begun", async () => {
    const framed = frameMessage(message(1));
    let arrive = (_chunk: Uint8Array) => {};
    const reader = new MessageReader(
      { read: () => new Promise((resolve) => arrive = resolve) },
      { timeout: 20 },
    );
    const first = reader.next();
    await new Promise((resolve) => setTimeout(resolve, 40));
    arrive(framed);
    assertEquals(await first, { payload: message(1) });

    const second = reader.next();
    arrive(framed.slice(0, 2));
    await assertRejects(() => second, Error, "did not arrive in time");
  });

  it("reads any number of messages from one chunk", async () => {
    const count = 200_000;
    // Each is one empty frame.
    const reader = new MessageReader(
      createReadable([new Uint8Array(4 * count)]),
    );
    assertEquals(await reader.next(), { payload: message() });
  });

  it("gives no more messages when it is stopped", async () => {
    const framed = frameMessage(message(1));
    const reader = new MessageReader(
      createReadable([join(framed, framed)], never),
    );
    await reader.next();
    const reason = new Error("stop");
    reader.stop(reason);
    assertStrictEquals(await assertRejects(() => reader.next()), reason);

    const waiting = new MessageReader(createReadable([], never));
    const next = waiting.next();
    waiting.stop(reason);
    assertStrictEquals(await assertRejects(() => next), reason);
  });
});
