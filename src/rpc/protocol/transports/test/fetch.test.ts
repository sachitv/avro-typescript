import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { FetchTransportOptions } from "../transport_helpers.ts";
import { createFetchTransport } from "../fetch.ts";

const URL_TEXT = "http://example.com/rpc";

/** Sends some bytes, and records what the transport passes to fetch. */
async function exchange(
  options: FetchTransportOptions = {},
  respond = () => new Response(new Uint8Array([7, 8])),
  endpoint: string | URL = URL_TEXT,
) {
  const requests: Array<[unknown, RequestInit]> = [];
  const { readable, writable } = await createFetchTransport(endpoint, {
    ...options,
    fetch: (url, init) => {
      requests.push([url, init!]);
      return Promise.resolve().then(respond);
    },
  })();
  assert(readable instanceof ReadableStream);
  assert(writable instanceof WritableStream);
  const writer = writable.getWriter();
  await writer.write(new Uint8Array([1, 2]));
  await writer.write(new Uint8Array([3]));
  assertEquals(requests, []);
  const closed = writer.close();
  return { closed, readable, requests };
}

describe("createFetchTransport", () => {
  it("sends the whole request when it is closed", async () => {
    const { closed, readable, requests } = await exchange();
    await closed;
    assertEquals(requests.length, 1);
    const [url, { body, headers, method }] = requests[0];
    assertEquals(url, URL_TEXT);
    assertEquals(body as Uint8Array, new Uint8Array([1, 2, 3]));
    assertEquals(method, "POST");
    assertEquals([...headers as Headers], [["content-type", "avro/binary"]]);
    assertEquals(await Array.fromAsync(readable), [new Uint8Array([7, 8])]);
  });

  it("applies custom options", async () => {
    const { closed, requests } = await exchange({
      method: "PUT",
      headers: { custom: "header" },
      init: { credentials: "include" },
    });
    await closed;
    const [, { credentials, headers, method }] = requests[0];
    assertEquals([method, credentials], ["PUT", "include"]);
    assertEquals((headers as Headers).get("content-type"), "avro/binary");
    assertEquals((headers as Headers).get("custom"), "header");
  });

  it("takes the method and headers of init too", async () => {
    const { closed, requests } = await exchange({
      init: { method: "PUT", headers: { "content-type": "custom/type" } },
    });
    await closed;
    const [, { headers, method }] = requests[0];
    assertEquals(method, "PUT");
    assertEquals([...headers as Headers], [["content-type", "custom/type"]]);
  });

  it("sends the headers of both options", async () => {
    const { closed, requests } = await exchange({
      headers: { authorization: "token", "x-both": "headers" },
      init: { headers: { "x-init": "1", "x-both": "init" } },
    });
    await closed;
    assertEquals([...requests[0][1].headers as Headers], [
      ["authorization", "token"],
      ["content-type", "avro/binary"],
      ["x-both", "headers"],
      ["x-init", "1"],
    ]);
  });

  it("supports URL endpoints", async () => {
    const { closed, requests } = await exchange(
      {},
      undefined,
      new URL(URL_TEXT),
    );
    await closed;
    assertEquals(requests[0][0], URL_TEXT);
  });

  it("uses the global fetch by default", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = () => Promise.resolve(new Response("ok"));
    try {
      const { readable, writable } = await createFetchTransport(URL_TEXT)();
      await (writable as WritableStream).close();
      assertEquals(
        await new Response(readable as ReadableStream).text(),
        "ok",
      );
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  it("fails when the status is not OK, without reading the body", async () => {
    let cancelled = false;
    const body = new ReadableStream({
      cancel() {
        cancelled = true;
        // This error is not the one that matters.
        throw new Error("cannot cancel");
      },
    });
    for (
      const response of [
        new Response(body, { status: 500 }),
        new Response(null, { status: 500 }),
      ]
    ) {
      const { closed, readable } = await exchange({}, () => response);
      const message = "The server responded with HTTP status 500.";
      await assertRejects(() => closed, Error, message);
      await assertRejects(() => Array.fromAsync(readable), Error, message);
    }
    assert(cancelled);
  });

  it("fails when there is no response", async () => {
    const { closed, readable } = await exchange({}, () => {
      throw new TypeError("no connection");
    });
    await assertRejects(() => closed, TypeError, "no connection");
    await assertRejects(
      () => Array.fromAsync(readable),
      TypeError,
      "no connection",
    );
  });

  it("does not send a request that is aborted", async () => {
    let sent = false;
    const { readable, writable } = await createFetchTransport(URL_TEXT, {
      fetch: () => {
        sent = true;
        return Promise.resolve(new Response());
      },
    })();
    await (writable as WritableStream).abort(new Error("stop"));
    await assertRejects(
      () => Array.fromAsync(readable as ReadableStream),
      Error,
      "stop",
    );
    assert(!sent);
  });
});
