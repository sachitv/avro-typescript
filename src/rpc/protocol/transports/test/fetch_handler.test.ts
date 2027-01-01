import { assert, assertEquals, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { RpcError } from "../../../definitions/rpc_error.ts";
import { Protocol } from "../../../protocol_core.ts";
import { createFetchTransport } from "../fetch.ts";
import {
  createFetchHandler,
  type FetchHandlerOptions,
} from "../fetch_handler.ts";

const URL_TEXT = "http://example.com/rpc";
const DATA = new URL(
  "../../../../../test-data/interop/rpc/python/",
  import.meta.url,
);

async function readProtocol(name: string): Promise<Protocol> {
  return Protocol.create(
    JSON.parse(await Deno.readTextFile(new URL(name, DATA))),
  );
}

async function createServer(options?: FetchHandlerOptions) {
  const server = await readProtocol("server.avpr");
  server.on("get", (request) => {
    const { id } = request as { id: number };
    if (id < 0) {
      throw new RpcError("string", "negative");
    }
    return { id, name: "Cup" };
  });
  return createFetchHandler(server, options);
}

/** Makes a client whose requests go to the function, and not to a network. */
async function createClient(respond: (request: Request) => Promise<Response>) {
  const client = await readProtocol("client.avpr");
  const emitter = client.createEmitter(createFetchTransport(URL_TEXT, {
    fetch: (url, init) => respond(new Request(url as string, init)),
  }));
  return (id: number) => client.emit("get", { id }, emitter);
}

function post(body?: BodyInit, contentType = "avro/binary"): Request {
  return new Request(URL_TEXT, {
    method: "POST",
    body,
    headers: { "content-type": contentType },
  });
}

describe("createFetchHandler", () => {
  it("answers the requests of createFetchTransport", async () => {
    const handler = await createServer();
    const statuses: number[] = [];
    const get = await createClient(async (request) => {
      const response = await handler(request);
      assertEquals(response.headers.get("content-type"), "avro/binary");
      statuses.push(response.status);
      return response;
    });
    assertEquals(await get(5), { id: 5 });
    assertEquals(await Promise.all([get(6), get(7)]), [{ id: 6 }, { id: 7 }]);
    await assertRejects(() => get(-1), RpcError, "negative");
    assertEquals(statuses, [200, 200, 200, 200, 200]);
  });

  it("only accepts POST", async () => {
    const handler = await createServer();
    const response = await handler(new Request(URL_TEXT));
    assertEquals(response.status, 405);
    assertEquals(response.headers.get("allow"), "POST");
  });

  it("only accepts the content type of Avro", async () => {
    const handler = await createServer();
    const statusOf = async (type: string) =>
      (await handler(post("x", type))).status;
    assertEquals(await statusOf("text/plain"), 415);
    assertEquals(await statusOf("avro/json"), 415);
    assertEquals(await statusOf("Avro/Binary; charset=x"), 400);
    const noType = new Request(URL_TEXT, {
      method: "POST",
      body: new Uint8Array(1),
    });
    assertEquals((await handler(noType)).status, 415);
  });

  it("refuses a request that it cannot read, and tells the server why", async () => {
    const errors: string[] = [];
    const requests: Request[] = [];
    const handler = await createServer({
      maxRequestSize: 100,
      onError: (error, request) => {
        errors.push(error.message);
        requests.push(request);
      },
    });
    const sent = [post(), post(new Uint8Array(101))];
    for (const request of sent) {
      assertEquals((await handler(request)).status, 400);
    }
    assertEquals(errors, [
      "no request payload",
      "request too large: 101 bytes (max: 100)",
    ]);
    assert(requests.every((request, i) => request === sent[i]));
  });

  it("also responds when onError throws", async () => {
    const handler = await createServer({
      onError: () => {
        throw new Error("no log");
      },
    });
    assertEquals((await handler(post(new Uint8Array([1])))).status, 400);
  });

  it("tells the server about errors without ErrorEvent too", async () => {
    const errors: Error[] = [];
    const handler = await createServer({
      onError: (error) => errors.push(error),
    });
    const { ErrorEvent } = globalThis;
    // deno-lint-ignore no-explicit-any
    delete (globalThis as any).ErrorEvent;
    try {
      await handler(post());
    } finally {
      globalThis.ErrorEvent = ErrorEvent;
    }
    assertEquals(errors.map((error) => error.message), ["no request payload"]);
  });
});

/*
 * The files were recorded with Apache's implementation for Python, by
 * scripts/generate_python_rpc_data.py. Client and server have different
 * protocols, so the first call takes two requests.
 */
describe("with Apache's implementation for Python", () => {
  const read = (number: number, kind: string) =>
    Deno.readFile(new URL(`${number}-${kind}.avro`, DATA));

  it("reads the responses of a server", async () => {
    let count = 0;
    const get = await createClient(async () =>
      new Response(await read(++count, "response"))
    );
    assertEquals(await get(5), { id: 5 });
    assertEquals(count, 2);
    assertEquals(await get(6), { id: 6 });
    await assertRejects(() => get(-1), RpcError, "negative");
    assertEquals(count, 4);
  });

  it("answers the requests of a client", async () => {
    const handler = await createServer();
    let count = 0;
    // What our client reads from the answers to the requests of the other one.
    const get = await createClient(async () =>
      await handler(post(await read(++count, "request")))
    );
    assertEquals(await get(0), { id: 5 });
    assertEquals(count, 2);
    assertEquals(await get(0), { id: 6 });
    await assertRejects(() => get(0), RpcError, "negative");
    assertEquals(count, 4);
  });
});
