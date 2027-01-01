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

  it("defines the types of a message in it", () => {
    const messages = {
      get: { request: [], response: POINT },
      set: { request: [{ name: "to", type: "geo.Point" }], response: "null" },
    };
    const definition = { protocol: "geo.P", messages };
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
      const definition = { protocol: "a.P", messages: { pay, use } };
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
    const definition = { protocol: "a.P", types: [money] };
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
        protocol: "a.P",
        messages: { one: pay(money), two: pay("a.Money") } as never,
      },
    );
  });

  it("refers to a recursive type inside it", () => {
    const tree = {
      name: "a.Tree",
      type: "record",
      fields: [{ name: "children", type: { type: "array", items: "a.Tree" } }],
    };
    const definition = {
      protocol: "a.P",
      types: [tree],
      messages: { copy: { request: [], response: "a.Tree" } },
    };
    assertEquals(roundTrip(definition), definition);
  });

  it("has the hash that older versions gave, if it was valid", () => {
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
    const protocol = Protocol.create({ protocol: "geo.P", types, messages });
    assertEquals(protocol.hashKey, "a9b489d9f5154b9ca73a47597f988c34");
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
    for (
      const m of [
        { request: [], response: point },
        { request: [{ name: "a", type: point }], response: "null" },
      ]
    ) {
      const definition = { protocol: "geo.P", messages: { m } };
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
