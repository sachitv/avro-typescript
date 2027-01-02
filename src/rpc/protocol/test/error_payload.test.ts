import { assert, assertEquals, assertStrictEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { createType } from "../../../type/create_type.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import {
  describeError,
  payloadToError,
  toDeclaredError,
  toError,
} from "../error_payload.ts";

const ERRORS = createType([
  "string",
  "null",
  { type: "error", name: "a.Bad", fields: [{ name: "code", type: "int" }] },
]) as UnionType;

function fail(): never {
  throw new Error("no");
}

describe("toDeclaredError", () => {
  it("returns an error that the message declares", () => {
    const value = { "a.Bad": { code: 7 } };
    for (
      const [thrown, expected] of [
        [new RpcError("a.Bad", { code: 7 }), value],
        [value, value],
        [new RpcError("string", "no"), { string: "no" }],
        [{ string: "no" }, { string: "no" }],
        [new RpcError("null", null), null],
        [null, null],
      ]
    ) {
      assertEquals(toDeclaredError(thrown, ERRORS), expected);
    }
  });

  it("returns undefined for everything else", () => {
    for (
      const thrown of [
        "boom",
        new Error("boom"),
        undefined,
        { code: 7 },
        // Not one of the message's errors, or not a valid one.
        new RpcError("a.Other", { code: 7 }),
        new RpcError("a.Bad", { code: "x" }),
        new RpcError("string", 7),
        { "a.Bad": { code: "x" } },
        Object.defineProperty({}, "a.Bad", { get: fail, enumerable: true }),
        new Proxy({}, { ownKeys: fail, get: fail, getPrototypeOf: fail }),
      ]
    ) {
      assertEquals(toDeclaredError(thrown, ERRORS), undefined);
    }
  });
});

describe("describeError", () => {
  it("returns the message of an error, or the value as text", () => {
    for (
      const [thrown, text] of [
        ["boom", "boom"],
        [" boom\n", " boom\n"],
        [new Error("boom"), "boom"],
        [Object.assign(new Error(), { message: 42 }), "42"],
        // Not an instance of Error, as one from another realm.
        [Object.setPrototypeOf(new Error("boom"), null), "boom"],
        [new RpcError("a.Other", { code: 7 }), "a.Other"],
        [123, "123"],
        [undefined, "undefined"],
        [{ code: 7n }, '{\n  "code": "7"\n}'],
      ]
    ) {
      assertEquals(describeError(thrown), text);
    }
  });

  it("does not fail for a value that cannot be read", () => {
    for (
      const thrown of [
        new Proxy({}, { ownKeys: fail, get: fail, getPrototypeOf: fail }),
        Object.defineProperty(new Error(), "message", { get: fail }),
        { toJSON: fail },
      ]
    ) {
      assertEquals(describeError(thrown), "unknown error");
    }
  });
});

describe("toError", () => {
  it("returns an error as it is", () => {
    const error = new RpcError("string", "no");
    assertStrictEquals(toError(error), error);
  });

  it("makes an error of anything else", () => {
    for (
      const [thrown, message] of [
        ["boom", "boom"],
        [undefined, "undefined"],
        [Object.create(null), "{}"],
        [{ toString: fail, toJSON: fail }, "unknown error"],
        [
          new Proxy({}, { ownKeys: fail, get: fail, getPrototypeOf: fail }),
          "unknown error",
        ],
      ]
    ) {
      const error = toError(thrown);
      assertEquals(error.message, message);
      assert(Object.is(error.cause, thrown));
    }
  });
});

describe("payloadToError", () => {
  it("unwraps the value", () => {
    for (
      const [payload, type, data] of [
        [{ string: "boom" }, "string", "boom"],
        [{ "a.Bad": { code: 7 } }, "a.Bad", { code: 7 }],
        [null, "null", null],
      ]
    ) {
      const error = payloadToError(payload);
      assertEquals([error.type, error.data], [type, data]);
    }
  });
});
