import { assertEquals, assertRejects, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { ConnectionFraming } from "../../protocol/connection_framing.ts";
import { getConnectionFraming } from "../../protocol/connection_framing.ts";
import type {
  BinaryDuplex,
  BinaryReadable,
  BinaryWritable,
} from "../../protocol/transports/transport_helpers.ts";
import { frameMessage } from "../../protocol/wire_format/framing.ts";
import {
  exchangeMessage,
  exchangeOverConnection,
  exchangeOverNewTransport,
} from "../helpers.ts";

/** A duplex that logs what is called on it, and records what is written. */
function createDuplex(
  calls: string[],
  {
    chunks = [],
    written = [],
  }: {
    chunks?: (Uint8Array | null)[];
    written?: Uint8Array[];
  } = {},
): BinaryDuplex {
  const readable: BinaryReadable = {
    read: () => {
      calls.push("read");
      return Promise.resolve(chunks.shift() ?? null);
    },
    cancel: (reason) => {
      calls.push(`cancel:${String(reason)}`);
      return Promise.resolve();
    },
  };
  const writable: BinaryWritable = {
    write: (chunk) => {
      calls.push("write");
      written.push(chunk);
      return Promise.resolve();
    },
    close: () => {
      calls.push("close");
      return Promise.resolve();
    },
    abort: (reason) => {
      calls.push(`abort:${String(reason)}`);
      return Promise.resolve();
    },
  };
  return { readable, writable };
}

describe("exchangeMessage", () => {
  it(
    "writes the request, closes the writable side, and returns the response",
    async () => {
      const calls: string[] = [];
      const written: Uint8Array[] = [];
      const request = new Uint8Array([1, 2, 3]);
      const payload = new Uint8Array([4, 5, 6]);
      const response = frameMessage(payload, { frameSize: 1024 });
      const duplex = createDuplex(calls, {
        chunks: [response],
        written,
      });

      assertEquals(await exchangeMessage(duplex, request), payload);
      assertEquals(written, [request]);
      assertEquals(calls, ["write", "close", "read", "cancel:undefined"]);
    },
  );
});

describe("exchangeOverNewTransport", () => {
  it("opens, exchanges, and returns the response", async () => {
    const calls: string[] = [];
    const duplex = createDuplex(calls);
    const response = new Uint8Array([1, 2, 3]);
    let opened: BinaryDuplex | undefined;
    let exchanged: BinaryDuplex | undefined;
    const { signal } = new AbortController();

    const result = await exchangeOverNewTransport(
      () => {
        opened = duplex;
        return Promise.resolve(duplex);
      },
      (duplex) => {
        exchanged = duplex;
        return Promise.resolve(response);
      },
      signal,
    );

    assertStrictEquals(result, response);
    assertStrictEquals(opened, duplex);
    assertStrictEquals(exchanged, duplex);
    assertEquals(calls, []);
  });

  it("ends the transport with the error when the exchange fails", async () => {
    const calls: string[] = [];
    const duplex = createDuplex(calls);
    const reason = new Error("exchange failed");

    const error = await assertRejects(() =>
      exchangeOverNewTransport(
        () => Promise.resolve(duplex),
        () => Promise.reject(reason),
        new AbortController().signal,
      )
    );
    await Promise.resolve();

    assertStrictEquals(error, reason);
    assertEquals(calls, [
      "cancel:Error: exchange failed",
      "abort:Error: exchange failed",
    ]);
  });

  it(
    "ends the transport when it opens after the signal is aborted",
    async () => {
      const calls: string[] = [];
      const duplex = createDuplex(calls);
      const controller = new AbortController();
      const reason = new Error("stop");
      let resolveOpen!: (duplex: BinaryDuplex) => void;
      const opening = new Promise<BinaryDuplex>((resolve) => {
        resolveOpen = resolve;
      });
      let exchanged = false;

      const result = exchangeOverNewTransport(
        () => opening,
        () => {
          exchanged = true;
          return Promise.resolve(new Uint8Array());
        },
        controller.signal,
      );
      controller.abort(reason);
      const error = await assertRejects(() => result);
      assertEquals(exchanged, false);
      resolveOpen(duplex);
      await Promise.resolve();
      await Promise.resolve();

      assertStrictEquals(error, reason);
      assertEquals(calls, ["cancel:Error: stop", "abort:Error: stop"]);
    },
  );

  it("does not exchange when the signal is already aborted", async () => {
    const calls: string[] = [];
    const duplex = createDuplex(calls);
    const reason = new Error("stop");
    let exchanged = false;

    const error = await assertRejects(() =>
      exchangeOverNewTransport(
        () => Promise.resolve(duplex),
        () => {
          exchanged = true;
          return Promise.resolve(new Uint8Array());
        },
        AbortSignal.abort(reason),
      )
    );
    await Promise.resolve();
    await Promise.resolve();

    assertStrictEquals(error, reason);
    assertEquals(exchanged, false);
    assertEquals(calls, ["cancel:Error: stop", "abort:Error: stop"]);
  });

  it("reports a transport that cannot be opened", async () => {
    const reason = new Error("cannot open");
    let exchanged = false;

    const error = await assertRejects(() =>
      exchangeOverNewTransport(
        () => Promise.reject(reason),
        () => {
          exchanged = true;
          return Promise.resolve(new Uint8Array());
        },
        new AbortController().signal,
      )
    );

    assertStrictEquals(error, reason);
    assertEquals(exchanged, false);
  });
});

describe("exchangeOverConnection", () => {
  const netty = getConnectionFraming({ framing: "netty" });

  it(
    "sends serial 1, returns the response, and closes the connection",
    async () => {
      const calls: string[] = [];
      const written: Uint8Array[] = [];
      const request = new Uint8Array([1, 2, 3]);
      const payload = new Uint8Array([4, 5, 6]);
      const framingArgs: [Uint8Array, number, number][] = [];
      const framing: ConnectionFraming = {
        ...netty,
        frame: (message, frameSize, serial) => {
          framingArgs.push([message, frameSize, serial]);
          return netty.frame(message, frameSize, serial);
        },
      };
      const duplex = createDuplex(calls, {
        chunks: [netty.frame(payload, Infinity, 1)],
        written,
      });

      const result = await exchangeOverConnection(duplex, request, framing);

      assertEquals(result, payload);
      assertEquals(framingArgs, [[request, Infinity, 1]]);
      assertEquals(written, [netty.frame(request, Infinity, 1)]);
      assertEquals(calls, [
        "write",
        "read",
        "cancel:undefined",
        "close",
      ]);
    },
  );

  it(
    "fails when no response arrives, and leaves the connection open",
    async () => {
      const calls: string[] = [];
      const duplex = createDuplex(calls, { chunks: [null] });

      const error = await assertRejects(
        () => exchangeOverConnection(duplex, new Uint8Array([1]), netty),
        Error,
      );

      assertEquals(error.message, "no framed message received");
      assertEquals(calls, ["write", "read"]);
    },
  );

  it(
    "fails when the response is for another request, and leaves the connection open",
    async () => {
      const calls: string[] = [];
      const duplex = createDuplex(calls, {
        chunks: [netty.frame(new Uint8Array([1]), Infinity, 7)],
      });

      const error = await assertRejects(
        () => exchangeOverConnection(duplex, new Uint8Array([1]), netty),
        Error,
      );

      assertEquals(
        error.message,
        "The server responded to request 7, which was not sent.",
      );
      assertEquals(calls, ["write", "read"]);
    },
  );

  it("refuses a response that is larger than a handshake can be", async () => {
    const calls: string[] = [];
    const header = new Uint8Array(12);
    const view = new DataView(header.buffer);
    view.setInt32(0, 1);
    view.setInt32(4, 1);
    view.setInt32(8, 5 * 1024 * 1024 + 1);
    const duplex = createDuplex(calls, { chunks: [header] });

    const error = await assertRejects(
      () => exchangeOverConnection(duplex, new Uint8Array([1]), netty),
      Error,
    );

    assertEquals(
      error.message,
      "message too large: 5242881 bytes (max: 5242880)",
    );
    assertEquals(calls, ["write", "read"]);
  });
});
