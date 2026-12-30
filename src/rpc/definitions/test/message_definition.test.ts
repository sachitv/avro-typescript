import { assertEquals, assertStrictEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { Type } from "../../../schemas/type.ts";
import { createType } from "../../../type/create_type.ts";
import { Message } from "../message_definition.ts";

describe("Message definition", () => {
  it("exposes JSON with documentation and one-way flag", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    const message = new Message("notify", {
      request: [],
      response: "null",
      doc: "test event",
      "one-way": true,
    }, opts);

    const json = message.toJSON();
    assertEquals(json.doc, "test event");
    assertEquals(json["one-way"], true);
    assertEquals(json.response, "null");
  });

  it("throws when one-way message declares a response other than null", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    assertThrows(() => {
      new Message("bad", {
        request: [],
        response: "int",
        "one-way": true,
      }, opts);
    });
  });

  it("throws when one-way message declares custom errors", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    assertThrows(() => {
      new Message("bad", {
        request: [],
        response: "null",
        errors: ["int"],
        "one-way": true,
      }, opts);
    });
  });

  it("throws when response is missing", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    assertThrows(() => {
      new Message("bad", {
        request: [],
        // deno-lint-ignore no-explicit-any
      } as any, opts);
    });
  });

  it("serializes custom errors in toJSON", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    const message = new Message("test", {
      request: [],
      response: "int",
      errors: ["int", "long"],
    }, opts);

    const json = message.toJSON();
    assertEquals(json.errors, ["int", "long"]);
  });

  it("exposes JSON without optional fields", () => {
    const opts = {
      namespace: "org.example",
      registry: new Map(),
    };
    const message = new Message("basic", {
      request: [],
      response: "string",
    }, opts);

    const json = message.toJSON();
    assertEquals(json.request, []);
    assertEquals(json.response, "string");
    assertEquals(json.doc, undefined);
    assertEquals(json["one-way"], undefined);
    assertEquals(json.errors, undefined);
  });
});

/*
 * The Avro specification, on messages: a request is "a list of named, typed
 * parameter schemas (this has the same form as the fields of a record
 * declaration)", and "a request parameter list is processed equivalently to an
 * anonymous record".
 */
describe("the request of a message", () => {
  function createMessage(request: unknown, registry = new Map<string, Type>()) {
    const attrs = { request: request as string[], response: "null" };
    return new Message("send", attrs, { namespace: "p", registry });
  }

  it("is a record of the parameters", () => {
    const { requestType } = createMessage([{ name: "to", type: "string" }]);
    const value = { to: "Ann" };
    assertEquals(
      requestType.fromSyncBuffer(requestType.toSyncBuffer(value)),
      value,
    );
  });

  it("has the name of the message, in the namespace of the protocol", () => {
    assertEquals(createMessage([]).requestType.getFullName(), "p.send");
  });

  it("keeps the default, aliases and order of a parameter", () => {
    const parameter = {
      name: "count",
      type: "int",
      default: 3,
      aliases: ["n"],
      order: "ignore",
    };
    const field = createMessage([parameter]).requestType.getField("count")!;
    assertEquals(
      [field.getDefault(), field.getAliases(), field.getOrder()],
      [3, ["n"], "ignore"],
    );
  });

  it("can have a parameter with getters", () => {
    class Parameter {
      get name(): string {
        return "to";
      }
      get type(): string {
        return "string";
      }
    }
    const { requestType } = createMessage([new Parameter()]);
    assertEquals(requestType.toSyncBuffer({ to: "" }).byteLength, 1);
  });

  it("does not register its name", () => {
    const registry = new Map<string, Type>();
    createMessage([], registry).requestType.getFields();
    assertEquals([...registry.keys()], []);
  });

  it("does not take the place of a type with the same name", () => {
    const registry = new Map<string, Type>();
    const send = createType({ type: "fixed", name: "p.send", size: 1 }, {
      registry,
    });
    const { requestType } = createMessage(
      [{ name: "a", type: "send" }],
      registry,
    );
    assertStrictEquals(requestType.getField("a")!.getType(), send);
  });

  it("can use a type that an earlier parameter defines", () => {
    const { requestType } = createMessage([
      { name: "a", type: { type: "fixed", name: "Id", size: 1 } },
      { name: "b", type: "Id" },
    ]);
    assertStrictEquals(
      requestType.getField("b")!.getType(),
      requestType.getField("a")!.getType(),
    );
  });

  it("does not register the types in it before its first use", () => {
    // So a message whose response is invalid leaves none of them behind.
    const registry = new Map<string, Type>();
    const type = { type: "enum", name: "Color", symbols: ["RED"] };
    createMessage([{ name: "color", type }], registry);
    assertEquals([...registry.keys()], []);
  });

  it("must be an array", () => {
    assertThrows(
      () => createMessage(undefined),
      Error,
      "The request of message send must be an array.",
    );
  });

  it("refuses a parameter without a type", () => {
    const { requestType } = createMessage([{ name: "to" }]);
    assertThrows(
      () => requestType.getFields(),
      Error,
      "A parameter of message send has no type: ",
    );
  });

  it("refuses a parameter that is null", () => {
    const { requestType } = createMessage([null]);
    assertThrows(
      () => requestType.getFields(),
      Error,
      "A parameter of message send has no type: null",
    );
  });

  it("refuses a parameter without a name", () => {
    const { requestType } = createMessage([{ type: "int" }]);
    assertThrows(
      () => requestType.getFields(),
      Error,
      "Invalid record field name: undefined",
    );
  });

  it("can be made without options", () => {
    const message = new Message("send", { request: [], response: "null" });
    assertEquals(message.requestType.getFullName(), "send");
  });
});
