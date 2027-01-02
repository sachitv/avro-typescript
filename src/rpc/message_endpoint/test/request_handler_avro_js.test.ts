import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { ProtocolDefinition } from "../../definitions/protocol_definitions.ts";
import type { MessageListener } from "../listener.ts";
import { Protocol } from "../../protocol_core.ts";
import {
  type CallRequestEnvelope,
  decodeCallRequestEnvelope,
  decodeCallResponse,
  encodeCallRequest,
} from "../../protocol/wire_format/messages.ts";
import { type HandleOptions, RequestHandler } from "../request_handler.ts";

const definition: ProtocolDefinition = {
  protocol: "HandlerProtocol",
  messages: {
    twice: { request: [{ name: "n", type: "int" }], response: "int" },
  },
};

function metadataWithId(id: number): CallRequestEnvelope["metadata"] {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, id);
  return new Map([["id", bytes]]);
}

function createHandler(
  handler: (n: number, metadata: CallRequestEnvelope["metadata"]) => number,
) {
  const protocol = Protocol.create(definition);
  const message = protocol.getMessage("twice")!;
  protocol.on("twice", (request, _listener, context) =>
    handler(
      (request as { n: number }).n,
      context!.metadata,
    ));
  const handler_ = new RequestHandler(
    { protocol } as unknown as MessageListener,
    {},
    Protocol.create,
    () => {},
  );
  const request = async (
    metadata: CallRequestEnvelope["metadata"],
    n = 3,
  ): Promise<CallRequestEnvelope> =>
    await decodeCallRequestEnvelope(
      await encodeCallRequest({
        metadata,
        messageName: message.name,
        request: { n },
        requestType: message.requestType,
      }),
      { expectHandshake: false },
    );
  const handle = async (
    envelope: CallRequestEnvelope,
    options: Partial<HandleOptions> = {},
  ) =>
    await decodeCallResponse(
      await handler_.handle(envelope, {
        signal: new AbortController().signal,
        ...options,
      }),
      {
        responseType: message.responseType,
        errorType: message.errorType,
      },
    );
  return { handle, request };
}

describe("RequestHandler for avro-js", () => {
  it("makes a negative id positive when negateId is true", async () => {
    const { handle, request } = createHandler((n) => n * 2);
    const envelope = await request(metadataWithId(-7));
    const response = await handle(envelope, { negateId: true });
    assertEquals(response.metadata, metadataWithId(7));
    assertEquals(response.payload, 6);
    assertEquals(response.isError, false);
    assertEquals(response.handshake, undefined);
  });

  it("keeps ids that are not four-byte negative ints as they are", async () => {
    const { handle, request } = createHandler((n) => n * 2);
    const shortId = new Uint8Array([1, 2, 3]);
    const cases: [
      CallRequestEnvelope["metadata"],
      CallRequestEnvelope["metadata"],
      Partial<HandleOptions>,
    ][] = [
      [metadataWithId(-7), metadataWithId(-7), {}],
      [metadataWithId(7), metadataWithId(7), { negateId: true }],
      [
        new Map([["id", shortId]]),
        new Map([["id", shortId]]),
        { negateId: true },
      ],
      [new Map(), new Map(), { negateId: true }],
    ];
    for (const [sent, received, options] of cases) {
      const envelope = await request(sent);
      const response = await handle(envelope, options);
      assertEquals(response.metadata, received);
      assertEquals(response.payload, 6);
    }
  });

  it("copies the id before the handler changes its metadata", async () => {
    // A Buffer in Node has a slice that shares memory, like subarray.
    class View extends Uint8Array {
      override slice(start?: number, end?: number) {
        return this.subarray(start, end);
      }
    }
    const memory = new View(12).fill(1);
    let seen: Uint8Array | undefined;
    const { handle, request } = createHandler((n, metadata) => {
      seen = new Uint8Array(metadata.get("id")!);
      metadata.get("id")!.fill(9);
      return n * 2;
    });
    const envelope = await request(metadataWithId(-7));
    memory.set(envelope.metadata.get("id")!, 4);
    envelope.metadata.set("id", memory.subarray(4, 8));
    const response = await handle(envelope);
    assertEquals(seen, metadataWithId(-7).get("id"));
    assertEquals(response.metadata, metadataWithId(-7));
    assertEquals(response.payload, 6);
  });
});
