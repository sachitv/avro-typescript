/*
 * Checks the npm package by itself, in Node:
 *
 *   deno task interop:npm     after `deno task npm:build`
 */
import assert from "node:assert/strict";
import { once } from "node:events";
import net from "node:net";
import { Readable, Writable } from "node:stream";
import { test } from "node:test";
import {
  AvroReader,
  AvroWriter,
  createType,
  Protocol,
} from "../../npm/esm/mod.js";

// deno-lint-ignore no-explicit-any
type Any = any;

const toStreams = (socket: net.Socket) => ({
  readable: Readable.toWeb(socket),
  writable: Writable.toWeb(socket),
});

/**
 * Starts a server that reads the errors of its listener from the given property.
 */
async function serve(property: "error" | "detail") {
  const protocol = Protocol.create({
    protocol: "Echo",
    messages: {
      echo: { request: [{ name: "text", type: "string" }], response: "string" },
    },
  });
  protocol.on("echo", ({ text }: Any) => text);
  const messages: string[] = [];
  const sockets: net.Socket[] = [];
  const server = net.createServer((socket) => {
    sockets.push(socket.on("error", () => {}));
    protocol.createListener(toStreams(socket), { mode: "stateful" })
      .addEventListener("error", (event: Any) => {
        // What a listener throws ends the process in Node.
        messages.push(event[property].message);
      });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as net.AddressInfo;
  const connect = async () => {
    const socket = net.connect(port, "127.0.0.1");
    sockets.push(socket);
    await once(socket, "connect");
    return socket;
  };
  // Open connections would keep the process running after a check that fails.
  const stop = () => {
    server.close();
    sockets.forEach((socket) => socket.destroy());
  };
  return { protocol, messages, connect, stop };
}

// Node has `ErrorEvent` since version 25. The error has to be in both places in
// every version, so that a server does not stop after an update of Node.
for (const property of ["error", "detail"] as const) {
  test(`a server that reads event.${property} survives invalid data`, async () => {
    const { protocol, messages, connect, stop } = await serve(property);
    try {
      const invalid = await connect();
      invalid.on("error", () => {});
      invalid.resume();
      invalid.end(new Uint8Array([0, 0, 0, 1, 0, 0, 0, 1, 255]));
      await once(invalid, "close");
      assert.equal(messages.length, 1);
      assert.equal(typeof messages[0], "string");

      const socket = await connect();
      const emitter = protocol.createEmitter(toStreams(socket));
      assert.equal(
        await protocol.emit("echo", { text: "still here" }, emitter),
        "still here",
      );
      emitter.destroy();
    } finally {
      stop();
    }
  });
}

test("values and files can be written and read", async () => {
  const schema = {
    type: "record",
    name: "Item",
    fields: [{ name: "id", type: "long" }, { name: "name", type: "string" }],
  };
  const item = { id: 2n ** 60n, name: "caf\u00e9" };
  const type = createType(schema);
  assert.deepEqual(
    type.fromBytes(new Uint8Array(type.toSyncBuffer(item))),
    item,
  );

  for (const codec of ["null", "deflate"]) {
    const { readable, writable } = new TransformStream();
    const file = new Response(readable).arrayBuffer();
    const writer = AvroWriter.toStream(writable, { schema, codec });
    await writer.append(item);
    await writer.close();
    const records: unknown[] = [];
    for await (
      const record of AvroReader.fromBuffer(await file).iterRecords()
    ) {
      records.push(record);
    }
    assert.deepEqual(records, [item]);
  }
});
