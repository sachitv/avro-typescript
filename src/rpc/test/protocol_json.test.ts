import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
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
      protocol: "P",
      namespace: "geo",
      types: [POINT, FAILURE],
      messages,
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("defines the types of a message in it", () => {
    const messages = {
      get: { request: [], response: POINT },
      set: { request: [{ name: "to", type: "geo.Point" }], response: "null" },
    };
    const definition = { protocol: "P", namespace: "geo", messages };
    assertEquals(roundTrip(definition), definition);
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

  it("can define a type in a request, and use it in the response", () => {
    const money = {
      name: "a.Money",
      type: "fixed",
      size: 8,
      logicalType: "decimal",
      precision: 10,
    };
    for (const type of [money, { ...POINT, name: "a.Point" }]) {
      const pay = {
        request: [{ name: "x", type }],
        response: type.name,
        errors: [type.name],
      };
      const use = {
        request: [{ name: "x", type: type.name }],
        response: "null",
      };
      const definition = {
        protocol: "P",
        namespace: "a",
        messages: { pay, use },
      };
      assertEquals(roundTrip(definition), definition);
    }
  });

  it("defines a logical type where it is used first, or in the types", () => {
    const money = {
      name: "a.Money",
      type: "fixed",
      size: 8,
      logicalType: "decimal",
      precision: 10,
    };
    const pay = (type: unknown) => ({
      request: [{ name: "x", type }],
      response: "null",
    });
    const definition = { protocol: "P", namespace: "a", types: [money] };
    assertEquals(roundTrip({ ...definition, messages: {} }), {
      ...definition,
      messages: {},
    });
    assertEquals(
      roundTrip({
        ...definition,
        messages: { one: pay("a.Money"), two: pay("a.Money") } as never,
      }),
      {
        protocol: "P",
        namespace: "a",
        messages: { one: pay(money), two: pay("a.Money") } as never,
      },
    );
  });

  it("defines what an unused type and a message share in the first", () => {
    // The types come before the messages. This one is written after the others,
    // as messages cannot refer to it.
    const unused = {
      name: "Unused",
      namespace: "",
      type: "record",
      fields: [{ name: "at", type: POINT }],
    };
    const messages = { where: { request: [], response: "geo.Point" } };
    const definition = {
      protocol: "P",
      namespace: "geo",
      types: [unused],
      messages,
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("refers to a recursive type inside it", () => {
    const tree = {
      name: "a.Tree",
      type: "record",
      fields: [{ name: "children", type: { type: "array", items: "a.Tree" } }],
    };
    const definition = {
      protocol: "P",
      namespace: "a",
      types: [tree],
      messages: { copy: { request: [], response: "a.Tree" } },
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("has the hash that older versions gave without a namespace", () => {
    const messages = {
      move: { request: [{ name: "to", type: POINT }], response: "null" },
      pay: {
        request: [],
        response: {
          name: "geo.Money",
          type: "fixed",
          size: 8,
          logicalType: "decimal",
          precision: 10,
        },
      },
    };
    const types = [{ name: "geo.Color", type: "enum", symbols: ["RED"] }];
    const definition = { types, messages };
    assertEquals(
      Protocol.create({ protocol: "P", ...definition }).hashKey,
      "a8c9347b800a10af711abbd70b027b8a",
    );
    // With a namespace it is another one since that is written on its own.
    for (
      const names of [{ protocol: "P", namespace: "geo" }, {
        protocol: "geo.P",
      }]
    ) {
      assertEquals(
        Protocol.create({ ...names, ...definition }).hashKey,
        "25269f2ca82c215d12d2d0e1434d4b59",
      );
    }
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

  it("is written on its own, as some only look for it there", () => {
    const names = { protocol: "P", namespace: "org.example" };
    const text = '{"protocol":"P","namespace":"org.example","messages":{}}';
    for (const definition of [names, { protocol: "org.example.P" }]) {
      assertEquals(Protocol.create(definition).toString(), text);
      assertEquals(roundTrip(definition), { ...names, messages: {} });
    }
    assertEquals(
      Protocol.create({ protocol: "P" }).toString(),
      '{"protocol":"P","messages":{}}',
    );
  });

  it("does not take in types that have none", () => {
    const point = { ...POINT, name: "Point", namespace: "" };
    const { types } = roundTrip({ protocol: "geo.P", types: [point] });
    assertEquals(types, [point]);
    for (
      const m of [
        { request: [], response: point },
        { request: [{ name: "a", type: point }], response: "null" },
      ]
    ) {
      const definition = { protocol: "P", namespace: "geo", messages: { m } };
      assertEquals(roundTrip(definition), definition);
      const protocol = Protocol.create(definition);
      assertEquals(protocol.getMessageDefinition("m"), m);
    }
    // Nothing can refer to such a type from inside a namespace.
    const m = { request: [], response: point };
    const n = { request: [], response: createType(point) };
    assertThrows(
      () => Protocol.create({ protocol: "geo.P", messages: { m, n } }),
      Error,
      "no portable syntax",
    );
  });
});

describe("a protocol that is refused", () => {
  it("leaves none of its types in the registry", () => {
    const own = createType({ name: "geo.Own", type: "record", fields: [] });
    const registry = new Map([["geo.Own", own]]);
    const ok = {
      request: [{ name: "at", type: POINT }],
      response: "geo.Point",
    };
    for (
      const bad of [
        { request: [], response: "Unknown" },
        // Only noticed when the fields are made, after all messages.
        { request: [], response: { ...FAILURE, fields: [{ name: "a" }] } },
      ]
    ) {
      assertThrows(() =>
        Protocol.create({ protocol: "P", messages: { ok, bad } }, { registry })
      );
      assertEquals([...registry], [["geo.Own", own]]);
    }
    Protocol.create({ protocol: "P", messages: { ok } }, { registry });
    assertEquals([...registry.keys()], ["geo.Own", "geo.Point"]);
  });
});
