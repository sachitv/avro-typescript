/*
 * What a server sends to a client that it does not know, over HTTP and over a
 * connection that stays open.
 */
import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { createType } from "../../type/create_type.ts";
import { ReadableTap } from "../../serialization/tap.ts";
import { Protocol } from "../protocol_core.ts";
import { MessageReader } from "../protocol/message_reader.ts";
import { toArrayBuffer } from "../protocol/protocol_helpers.ts";
import { createFetchHandler } from "../protocol/transports/fetch_handler.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import { readHandshakeResponseFromTap } from "../protocol/wire_format/handshake.ts";
import { encodeCallRequest } from "../protocol/wire_format/messages.ts";

const server = Protocol.create({
  protocol: "P",
  messages: { get: { request: [], response: "int" } },
});

/** Each sends one message to the server, and returns its response. */
const TRANSPORTS = {
  async "over HTTP"(request: Uint8Array, exposeProtocol?: boolean) {
    const handle = createFetchHandler(server, { exposeProtocol });
    const response = await handle(
      new Request("http://example.com/", {
        method: "POST",
        headers: { "content-type": "avro/binary" },
        body: new Uint8Array(request),
      }),
    );
    return await readMessage(response.body!);
  },
  async "over a connection"(request: Uint8Array, exposeProtocol?: boolean) {
    const pair = createInMemoryTransportPair();
    const client = toBinaryDuplex(await pair.clientFactory());
    const listener = server.createListener(await pair.accept(), {
      mode: "stateful",
      exposeProtocol,
    });
    await client.writable.write(request);
    const response = await new MessageReader(client.readable).next();
    await client.writable.close();
    await listener.waitForClose();
    return response!.payload;
  },
};

async function readMessage(body: ReadableStream<Uint8Array>) {
  const { readable } = toBinaryDuplex({
    readable: body,
    writable: new WritableStream(),
  });
  return (await new MessageReader(readable).next())!.payload;
}

async function askWith(
  send: typeof TRANSPORTS["over HTTP"],
  clientProtocol: string | null,
  exposeProtocol?: boolean,
) {
  const request = await encodeCallRequest({
    handshake: {
      clientHash: new Uint8Array(16).fill(1),
      clientProtocol,
      serverHash: new Uint8Array(16).fill(2),
    },
    messageName: "get",
    request: {},
    requestType: createType({ type: "record", name: "R", fields: [] }),
  });
  const { meta: _, ...response } = await readHandshakeResponseFromTap(
    new ReadableTap(
      toArrayBuffer(await send(frameMessage(request), exposeProtocol)),
    ),
  );
  return response;
}

for (const [name, send] of Object.entries(TRANSPORTS)) {
  describe(`the response to an unknown client ${name}`, () => {
    for (const exposeProtocol of [undefined, true, false]) {
      it(`with exposeProtocol ${exposeProtocol}`, async () => {
        // avsc fails if there is a hash without the protocol.
        const isHidden = exposeProtocol === false;
        assertEquals(await askWith(send, null, exposeProtocol), {
          match: "NONE",
          serverProtocol: isHidden ? null : server.toString(),
          serverHash: isHidden ? null : server.getHashBytes(),
        });
      });

      it(`that is refused, with exposeProtocol ${exposeProtocol}`, async () => {
        for (const clientProtocol of ["{bad", server.toString()]) {
          assertEquals(await askWith(send, clientProtocol, exposeProtocol), {
            match: "NONE",
            serverProtocol: null,
            serverHash: null,
          });
        }
      });
    }
  });
}
