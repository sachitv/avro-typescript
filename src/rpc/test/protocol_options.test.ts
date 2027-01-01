import { assertEquals, assertStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { InterpretedWriterStrategy } from "../../schemas/complex/record_writer_strategy.ts";
import type { RecordType } from "../../schemas/complex/record_type.ts";
import type {
  ProtocolDefinition,
  ProtocolOptions,
} from "../definitions/protocol_definitions.ts";
import { Protocol } from "../protocol_core.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";

const DEFINITION: ProtocolDefinition = {
  protocol: "Store",
  types: [
    {
      name: "Item",
      type: "record",
      fields: [
        { name: "id", type: "long" },
        { name: "note", type: ["null", "string"] },
      ],
    },
    {
      name: "Missing",
      type: "error",
      fields: [{ name: "near", type: ["null", "long"] }],
    },
  ],
  messages: {
    find: {
      request: [{ name: "id", type: ["null", "long"] }],
      response: "Item",
      errors: ["Missing", {
        name: "Busy",
        type: "error",
        fields: [{ name: "seconds", type: ["null", "long"] }],
      }],
    },
  },
};

/** Calls `find` with the options on one side, and the defaults on the other. */
async function call(
  client: ProtocolOptions,
  server: ProtocolOptions,
  request: unknown,
  response: unknown,
) {
  const pair = createInMemoryTransportPair();
  const serverProtocol = Protocol.create(DEFINITION, server);
  let received: unknown;
  serverProtocol.on("find", (request) => {
    received = request;
    return response;
  });
  pair.accept().then((duplex) => serverProtocol.createListener(duplex));
  const clientProtocol = Protocol.create(DEFINITION, client);
  const result = await clientProtocol.emit(
    "find",
    request,
    clientProtocol.createEmitter(pair.clientFactory),
  );
  return { received, result };
}

describe("the options of a protocol", () => {
  const PLAIN: ProtocolOptions = { wrapUnions: "auto", longEncoding: "number" };

  it("decide how the values of a call look, on each side", async () => {
    assertEquals(
      await call(PLAIN, {}, { id: 1 }, { id: 1n, note: { string: "a" } }),
      { received: { id: { long: 1n } }, result: { id: 1, note: "a" } },
    );
    assertEquals(
      await call({}, PLAIN, { id: { long: 1n } }, { id: 1, note: "a" }),
      { received: { id: 1 }, result: { id: 1n, note: { string: "a" } } },
    );
  });

  it("leave the union of errors wrapped, but not what is in it", () => {
    const { errorType } = Protocol.create(DEFINITION, PLAIN).getMessage(
      "find",
    )!;
    for (
      const error of [
        { string: "no" },
        { Missing: { near: 3 } },
        { Busy: { seconds: 3 } },
      ]
    ) {
      assertEquals(
        errorType.fromSyncBuffer(errorType.toSyncBuffer(error)),
        error,
      );
    }
  });

  it("do not change the text, or the hash", () => {
    const expected = Protocol.create(DEFINITION);
    for (
      const options of [
        PLAIN,
        { validate: false, writerStrategy: new InterpretedWriterStrategy() },
      ]
    ) {
      const protocol = Protocol.create(DEFINITION, options);
      assertEquals(protocol.toString(), expected.toString());
      assertEquals(protocol.hashKey, expected.hashKey);
    }
  });

  it("include validate and the writer strategy", () => {
    const fields = [{ name: "on", type: "boolean" }];
    const definition: ProtocolDefinition = {
      protocol: "Switch",
      types: [
        { name: "State", type: "record", fields },
      ],
      messages: {
        set: {
          request: fields,
          response: "State",
          errors: [{ name: "Stuck", type: "error", fields }],
        },
      },
    };
    const writerStrategy = new InterpretedWriterStrategy();
    const typesOf = (options: ProtocolOptions) => {
      const protocol = Protocol.create(definition, options);
      const { requestType, responseType, errorType } = protocol.getMessage(
        "set",
      )!;
      return [
        requestType,
        responseType as RecordType,
        errorType.getTypes()[1] as RecordType,
        protocol.getType("State") as RecordType,
      ];
    };

    // Not a boolean, but it can be written as one.
    const wrong = { on: "yes" };
    for (const type of typesOf({ validate: false, writerStrategy })) {
      assertStrictEquals(type.getWriterStrategy(), writerStrategy);
      assertEquals(type.toSyncBuffer(wrong), Uint8Array.of(1).buffer);
    }
    for (const type of typesOf({})) {
      assertThrows(() => type.toSyncBuffer(wrong), Error, "yes");
    }
  });
});
