import { assertEquals, assertRejects, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../../../type/create_type.ts";
import type { ProtocolDefinition } from "../../../definitions/protocol_definitions.ts";
import { Protocol } from "../../../protocol_core.ts";
import { createFetchTransport } from "../../transports/fetch.ts";
import { createFetchHandler } from "../../transports/fetch_handler.ts";
import { createInMemoryTransportPair } from "../../transports/in_memory.ts";
import type { HandshakeRequestMessage } from "../handshake.ts";
import {
  decodeCallRequest,
  decodeCallRequestEnvelope,
  decodeCallResponse,
  encodeCallRequest,
  encodeCallResponse,
} from "../messages.ts";
import { RequestTap } from "../request_tap.ts";

const MILLION = 1_000_000;
const NULLS = createType({ type: "array", items: "null" });
const ERRORS = createType(["string"]);
const nulls = (count: number) => new Array(count).fill(null);

const DEFINITION: ProtocolDefinition = {
  protocol: "P",
  messages: {
    count: {
      request: [{ name: "values", type: { type: "array", items: "null" } }],
      response: "int",
    },
    make: {
      request: [{ name: "count", type: "int" }],
      response: { type: "array", items: "null" },
    },
  },
};

/** Connects a client and a server in both ways, and counts the handled calls. */
async function connect() {
  let handled = 0;
  const server = Protocol.create(DEFINITION)
    .on("count", (request) => {
      handled++;
      return (request as { values: null[] }).values.length;
    })
    .on("make", (request) => nulls((request as { count: number }).count));
  const client = Protocol.create(DEFINITION);
  const handle = createFetchHandler(server);
  const pair = createInMemoryTransportPair();
  const connection = await pair.clientFactory();
  server.createListener(await pair.accept(), { mode: "stateful" })
    .addEventListener("error", () => {});
  return {
    client,
    emitters: [
      client.createEmitter(createFetchTransport("http://example.com/", {
        fetch: (url, init) => handle(new Request(url as string, init)),
      })),
      client.createEmitter(connection),
    ],
    handled: () => handled,
  };
}

describe("the values of a request that take no bytes", () => {
  it("are limited to a million for the server", async () => {
    const { client, emitters, handled } = await connect();
    for (const emitter of emitters) {
      const count = (n: number) =>
        client.emit("count", { values: nulls(n) }, emitter);
      const before = handled();
      assertEquals(await count(MILLION), MILLION);
      await assertRejects(() => count(MILLION + 1));
      // The server can still be used, and has not called the handler.
      assertEquals(await count(1), 1);
      assertEquals(handled() - before, 2);
    }
    emitters.forEach((emitter) => emitter.destroy());
  });

  it("are not limited like that in a response", async () => {
    const { client, emitters } = await connect();
    for (const emitter of emitters) {
      const values = await client.emit(
        "make",
        { count: MILLION + 1 },
        emitter,
      ) as null[];
      assertEquals(values.length, MILLION + 1);
      emitter.destroy();
    }
    const data = await encodeCallResponse({
      isError: false,
      payload: nulls(MILLION + 1),
      responseType: NULLS,
      errorType: ERRORS,
    });
    const options = { responseType: NULLS, errorType: ERRORS };
    for (const expectHandshake of [false, undefined]) {
      const { payload } = await decodeCallResponse(data, {
        ...options,
        expectHandshake,
      });
      assertEquals((payload as null[]).length, MILLION + 1);
    }
  });

  it("are limited however the request is decoded", async () => {
    const handshake: HandshakeRequestMessage = {
      clientHash: new Uint8Array(16),
      clientProtocol: null,
      serverHash: new Uint8Array(16),
      meta: null,
    };
    const limits = async (read: () => Promise<unknown>) =>
      await assertRejects(read, RangeError, "more than 1000000 values");
    for (
      const [init, ...choices] of [
        [{}, false, undefined],
        [{ handshake }, true, undefined],
      ] as const
    ) {
      const data = await encodeCallRequest({
        ...init,
        messageName: "count",
        request: nulls(MILLION + 1),
        requestType: NULLS,
      });
      for (const expectHandshake of choices) {
        const envelope = await decodeCallRequestEnvelope(data, {
          expectHandshake,
        });
        assertEquals(envelope.messageName, "count");
        await limits(() => NULLS.read(envelope.bodyTap));
        await limits(() =>
          decodeCallRequest(data, { requestType: NULLS, expectHandshake })
        );
      }
    }
  });

  it("are limited when the server has defaults with more", async () => {
    const empty = { type: "record", name: "Row", fields: [] };
    const field = {
      name: "nulls",
      type: { type: "array", items: "null" },
      default: new Array(8).fill(null),
    };
    const create = (items: unknown) =>
      Protocol.create({
        protocol: "P",
        messages: {
          count: {
            request: [{ name: "rows", type: { type: "array", items } }],
            response: "int",
          },
        },
      } as ProtocolDefinition);
    let calls = 0;
    const server = create({ ...empty, fields: [field] })
      .on("count", (request) => {
        calls++;
        return (request as { rows: unknown[] }).rows.length;
      });
    const handle = createFetchHandler(server);
    const client = create(empty);
    const emitter = client.createEmitter(
      createFetchTransport("http://example.com/", {
        fetch: (url, init) => handle(new Request(url as string, init)),
      }),
    );
    // Each row is 10 values: itself, its array, and the 8 nulls in that.
    const rows = (length: number) => Array.from({ length }, () => ({}));
    assertEquals(
      await client.emit("count", { rows: rows(MILLION / 10) }, emitter),
      MILLION / 10,
    );
    await assertRejects(() =>
      client.emit("count", { rows: rows(MILLION / 10 + 1) }, emitter)
    );
    assertEquals(calls, 1);
    emitter.destroy();
  });
});

describe("RequestTap", () => {
  it("only counts items that take no bytes", () => {
    const tap = new RequestTap(new ArrayBuffer(0));
    tap.claimItems(MILLION, 1);
    // Nothing is left, and these do not change that.
    tap.claimItems(5 * MILLION);
    tap.claimItems(5 * MILLION, 0);
    tap.claimItems(5 * MILLION, -1);
    assertThrows(() => tap.claimItems(1, 1), RangeError, "1000000 values");
  });
});
