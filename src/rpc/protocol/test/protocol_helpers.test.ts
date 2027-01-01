import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  bytesEqual,
  bytesToHex,
  errorToPayload,
  int32ToBytes,
  metadataWithId,
  namespaceOf,
  normalizeProtocolName,
  stringifyProtocol,
  toArrayBuffer,
} from "../protocol_helpers.ts";
import { Protocol } from "../../protocol_core.ts";

describe("protocol helpers", () => {
  it("normalizes names with namespace", () => {
    assertEquals(
      normalizeProtocolName("Calculator", "org.example"),
      "org.example.Calculator",
    );
    assertEquals(
      normalizeProtocolName("org.example.Calculator"),
      "org.example.Calculator",
    );
  });

  it("constructs metadata copies and adds id", () => {
    const base = new Map([["key", new Uint8Array([1, 2, 3])]]);
    const metadata = metadataWithId(7, base) as Map<string, Uint8Array>;
    assertEquals(metadata.get("id"), int32ToBytes(7));
    assertEquals(metadata.get("key"), new Uint8Array([1, 2, 3]));
    assert(metadata.get("key") !== base.get("key")); // Ensure copy
    assert(metadata.has("key"));
  });

  it("compares bytes and renders hex", () => {
    const bytes = new Uint8Array([0x12, 0xab]);
    assertEquals(bytesToHex(bytes), "12ab");
    assert(bytesEqual(bytes, new Uint8Array([0x12, 0xab])));
    assert(!bytesEqual(bytes, new Uint8Array([0x12])));
    assert(!bytesEqual(bytes, new Uint8Array([0x12, 0xac])));
  });

  it("converts bytes to ArrayBuffer", () => {
    const bytes = new Uint8Array([1, 2, 3, 4]);
    const view = toArrayBuffer(bytes);
    assertEquals(view.byteLength, 4);
  });

  it("converts errors to payloads", () => {
    assertEquals(errorToPayload("boom"), { string: "boom" });
    assertEquals(errorToPayload(new Error("boom")), { string: "boom" });
    assertEquals(errorToPayload(123), { string: "123" });
  });

  it("throws on missing protocol name", () => {
    assertThrows(
      () => normalizeProtocolName(""),
      Error,
      "missing protocol name",
    );
  });

  it("constructs metadata from array and adds id", () => {
    const original = new Uint8Array([1, 2, 3]);
    const base: [string, Uint8Array][] = [["key", original]];
    const metadata = metadataWithId(42, base) as Map<string, Uint8Array>;
    assertEquals(metadata.get("id"), int32ToBytes(42));
    assertEquals(metadata.get("key"), new Uint8Array([1, 2, 3]));
    assert(metadata.get("key") !== original); // Ensure copy
  });

  it("constructs metadata from object and adds id", () => {
    const original = new Uint8Array([4, 5, 6]);
    const base = { key: original };
    const metadata = metadataWithId(99, base) as Map<string, Uint8Array>;
    assertEquals(metadata.get("id"), int32ToBytes(99));
    assertEquals(metadata.get("key"), new Uint8Array([4, 5, 6]));
    assert(metadata.get("key") !== original); // Ensure copy
  });

  it("converts int32 to bytes", () => {
    assertEquals(int32ToBytes(0), new Uint8Array([0, 0, 0, 0]));
    assertEquals(int32ToBytes(1), new Uint8Array([0, 0, 0, 1]));
    assertEquals(int32ToBytes(256), new Uint8Array([0, 0, 1, 0]));
  });

  it("finds the namespace of a full name", () => {
    assertEquals(namespaceOf("org.example.Calculator"), "org.example");
    assertEquals(namespaceOf("Calculator"), "");
  });

  it("stringifies a protocol", () => {
    const messages = {
      add: {
        request: [{ name: "a", type: "int" }],
        response: "int",
        doc: "Adds",
      },
      log: { request: [], response: "null", "one-way": true },
    };
    assertEquals(
      stringifyProtocol(Protocol.create({ protocol: "P", messages }), []),
      JSON.stringify({ protocol: "P", messages }),
    );
    assertEquals(
      stringifyProtocol(Protocol.create({ protocol: "P" }), []),
      '{"protocol":"P","messages":{}}',
    );
  });
});
