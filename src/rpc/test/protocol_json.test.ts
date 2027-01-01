import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { RecordType } from "../../schemas/complex/record_type.ts";
import { createType } from "../../type/create_type.ts";
import type { ProtocolDefinition } from "../definitions/protocol_definitions.ts";
import { Protocol } from "../protocol_core.ts";

/** Checks that the text defines the same protocol, and returns its JSON. */
function roundTrip(definition: ProtocolDefinition) {
  const protocol = Protocol.create(definition);
  const text = protocol.toString();
  const json = JSON.parse(text) as
    & ProtocolDefinition
    & Required<Pick<ProtocolDefinition, "messages">>;
  const copy = Protocol.create(json);
  assertEquals(copy.toString(), text);
  assertEquals(copy.hashKey, protocol.hashKey);
  for (const [name, message] of protocol.getMessages()) {
    assertEquals(copy.getMessage(name)!.toJSON(), message.toJSON());
  }
  return json;
}

const POINT = {
  name: "geo.Point",
  type: "record",
  fields: [{ name: "x", type: "int" }],
};
const FAILURE = {
  name: "geo.Failure",
  type: "error",
  fields: [{ name: "at", type: "geo.Point" }],
};

describe("the text of a protocol", () => {
  it("defines each type once, and then refers to it", () => {
    const messages = {
      move: {
        request: [{ name: "from", type: "geo.Point" }],
        response: "geo.Point",
        errors: ["geo.Failure"],
      },
      all: {
        request: [],
        response: { type: "array", items: ["null", "geo.Point"] },
      },
    };
    const definition = {
      protocol: "geo.P",
      types: [POINT, FAILURE],
      messages,
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("defines types of messages before the messages", () => {
    const json = roundTrip({
      protocol: "P",
      namespace: "geo",
      messages: {
        get: { request: [], response: POINT },
        set: { request: [{ name: "to", type: "Point" }], response: "null" },
      },
    });
    assertEquals(json.types, [POINT]);
    assertEquals(json.messages.get.response, "geo.Point");
    assertEquals(
      json.messages.set.request as unknown,
      [{ name: "to", type: "geo.Point" }],
    );
  });

  it("can have a type that is called like a message", () => {
    const definition = {
      protocol: "P",
      types: [{ name: "echo", type: "record", fields: [] }],
      messages: {
        echo: { request: [{ name: "v", type: "echo" }], response: "echo" },
      },
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("writes recursive types and logical types of named ones", () => {
    roundTrip({
      protocol: "a.P",
      types: [
        {
          name: "Tree",
          type: "record",
          fields: [{
            name: "children",
            type: { type: "array", items: "Tree" },
          }],
        },
      ],
      messages: {
        sum: {
          request: [{ name: "tree", type: "Tree" }],
          response: {
            type: "fixed",
            name: "Money",
            size: 8,
            logicalType: "decimal",
            precision: 10,
          },
        },
        half: { request: [{ name: "of", type: "Money" }], response: "Tree" },
      },
    });
  });

  it("keeps defaults, aliases and the order of parameters", () => {
    const request = [
      { name: "a", type: "int", default: 1, aliases: ["b"] },
      { name: "c", type: "string", order: "ignore" },
    ];
    const json = roundTrip({
      protocol: "P",
      messages: { m: { request, response: "null" } },
    });
    assertEquals(json.messages.m.request as unknown, request);
  });
});

describe("the namespace of a protocol", () => {
  it("comes from a name with dots, like that of a schema", () => {
    const point = { ...POINT, name: "Point" };
    for (
      const names of [
        { protocol: "geo.P" },
        { protocol: "geo.P", namespace: "ignored" },
        { protocol: "P", namespace: "geo" },
      ]
    ) {
      const protocol = Protocol.create({ ...names, types: [point] });
      assertEquals(protocol.getName(), "geo.P");
      assertEquals(protocol.getProtocolInfo().namespace, "geo");
      assert(protocol.getType("geo.Point"));
    }
    const protocol = Protocol.create({ protocol: "P", types: [point] });
    assertEquals(protocol.getProtocolInfo().namespace, undefined);
    assert(protocol.getType("Point"));
  });

  it("does not take in types that have none", () => {
    const point = { ...POINT, name: "Point", namespace: "" };
    const { types } = roundTrip({ protocol: "geo.P", types: [point] });
    assertEquals(types, [point]);
    // Nothing can refer to such a type from inside a namespace.
    assertThrows(
      () =>
        Protocol.create({
          protocol: "geo.P",
          messages: {
            m: { request: [], response: point },
            n: { request: [], response: createType(point) },
          },
        }),
      Error,
      "no portable syntax",
    );
  });
});

describe("an error type", () => {
  it("stays one in its schema, as a message can only fail with those", () => {
    const schema = { name: "E", type: "error", fields: [] };
    const error = createType(schema);
    assertEquals(error.toJSON(), schema);
    assert((error as RecordType).isError());

    const record = createType({ ...schema, type: "record" }) as RecordType;
    assertEquals(record.toJSON(), { ...schema, type: "record" });
    assert(!record.isError());
    assert(
      !new RecordType({ fullName: "E", namespace: "", aliases: [], fields: [] })
        .isError(),
    );
  });

  it("is read from and into a record of the same name", () => {
    const fields = [{ name: "code", type: "int" }];
    const error = createType({ name: "E", type: "error", fields });
    const record = createType({ name: "E", type: "record", fields });
    const buffer = error.toSyncBuffer({ code: 3 });
    assertEquals(
      record.createResolver(error).fromBytes(new Uint8Array(buffer)),
      { code: 3 },
    );
    assertEquals(
      error.createResolver(record).fromBytes(new Uint8Array(buffer)),
      { code: 3 },
    );
  });
});
