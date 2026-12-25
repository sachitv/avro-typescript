import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  encodeError,
  encodeHeader,
  encodeValue,
  ENGINE_MESSAGE,
} from "./encode.ts";

describe("encodeValue", () => {
  it("tells apart doubles that JSON cannot hold", () => {
    assertEquals(
      [NaN, Infinity, -Infinity, -0, 0, 1.5].map(encodeValue),
      [
        { $number: "NaN" },
        { $number: "Infinity" },
        { $number: "-Infinity" },
        { $number: "-0" },
        0,
        1.5,
      ],
    );
  });

  it("tells undefined apart from null", () => {
    assertEquals(encodeValue([undefined, null]), [{ $undefined: true }, null]);
  });

  it("tells apart dates from each other, from {}, and invalid dates", () => {
    assertEquals(encodeValue(new Date(1000)), { $date: 1000 });
    assertEquals(encodeValue(new Date(2000)), { $date: 2000 });
    assertEquals(encodeValue(new Date(Number.NaN)), {
      $date: "Invalid Date",
    });
    assertEquals(encodeValue({}), {});
    assertEquals(encodeValue({ at: new Date(1000) }), {
      at: { $date: 1000 },
    });
  });

  it("keeps bigints, bytes, and map entry order", () => {
    assertEquals(
      encodeValue({
        n: 5n,
        b: Uint8Array.of(0, 255),
        m: new Map([["z", 1], ["a", 2]]),
        l: [null, "s"],
      }),
      {
        n: { $bigint: "5" },
        b: { $bytes: "00ff" },
        m: { $map: [["z", 1], ["a", 2]] },
        l: [null, "s"],
      },
    );
  });
});

describe("encodeError", () => {
  it("records thrown values that are not errors", () => {
    for (const thrown of [undefined, null, "bad"]) {
      assertEquals(encodeError(thrown), {
        name: "not an Error",
        message: String(thrown),
      });
    }
  });

  it("keeps the message of errors the library builds", () => {
    assertEquals(encodeError(new TypeError("bad")), {
      name: "TypeError",
      message: "bad",
    });
  });

  it("records only the name of errors the engine builds", () => {
    let error: unknown;
    try {
      JSON.parse("{not json");
    } catch (e) {
      error = e;
    }
    assertEquals(encodeError(error), {
      name: "SyntaxError",
      message: ENGINE_MESSAGE,
    });
  });

  it("records only the name of engine-built TypeErrors", () => {
    const calls = [
      () => ({} as { decode: () => void }).decode(),
      () => (undefined as unknown as { decode: () => void }).decode(),
    ];
    for (const call of calls) {
      assertEquals(encodeError(assertThrows(call, TypeError)), {
        name: "TypeError",
        message: ENGINE_MESSAGE,
      });
    }
  });
});

describe("encodeHeader", () => {
  it("records the magic and keeps a __proto__ metadata key", () => {
    const encoded = encodeHeader({
      magic: Uint8Array.of(0x4f, 0x62, 0x6a, 0x01),
      meta: new Map<string, Uint8Array>([
        ["avro.schema", new TextEncoder().encode('"int"')],
        ["__proto__", Uint8Array.of(0x6b)],
      ]),
      sync: Uint8Array.of(1, 2),
    });

    assertEquals(encoded.magic, "4f626a01");
    assertEquals(encoded.sync, "0102");
    assertEquals(
      Object.prototype.hasOwnProperty.call(encoded.meta, "__proto__"),
      true,
    );
    assertEquals(encoded.meta["__proto__"], "6b");
    assertEquals(encoded.meta["avro.schema"], "22696e7422");
  });
});
