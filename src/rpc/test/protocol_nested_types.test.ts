import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { ProtocolDefinition } from "../definitions/protocol_definitions.ts";
import { Protocol } from "../protocol_core.ts";

const DEFINITION: ProtocolDefinition = {
  protocol: "P",
  types: [{
    type: "record",
    name: "Outer",
    fields: [{
      name: "color",
      type: { type: "enum", name: "Color", symbols: ["RED"] },
    }],
  }],
  messages: {
    echo: { request: [{ name: "text", type: "string" }], response: "string" },
  },
};

describe("a protocol with a type inside another one", () => {
  it("keeps its hash, so that peers on older versions accept it", () => {
    // The hash from before nested types were registered up front.
    assertEquals(
      Protocol.create(DEFINITION).hashKey,
      "af8a3acf8e919768fb47972b218a3485",
    );
  });

  it("lists only the outer type", () => {
    const { types } = JSON.parse(Protocol.create(DEFINITION).toString());
    assertEquals(types, DEFINITION.types);
  });

  it("can be created again from its text", () => {
    const protocol = Protocol.create(DEFINITION);
    const copy = Protocol.create(JSON.parse(protocol.toString()));
    assertEquals(copy.hashKey, protocol.hashKey);
  });
});

describe("a protocol with a type that is used before its definition", () => {
  it("defines that type where it is used first", () => {
    const b = {
      type: "record",
      name: "B",
      fields: [{ name: "x", type: "int" }],
    };
    const a = { type: "record", name: "A", fields: [{ name: "b", type: "B" }] };
    const protocol = Protocol.create({ protocol: "P", types: [a, b] });
    const text = protocol.toString();
    // Peers could not read a text that defines B twice, or uses it before.
    assertEquals(JSON.parse(text).types, [
      { name: "A", type: "record", fields: [{ name: "b", type: b }] },
    ]);
    assertEquals(Protocol.create(JSON.parse(text)).toString(), text);
  });
});
