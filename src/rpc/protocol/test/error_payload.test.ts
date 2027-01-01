import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { UnionType } from "../../../schemas/complex/union_type.ts";
import { createType } from "../../../type/create_type.ts";
import { RpcError } from "../../definitions/rpc_error.ts";
import { errorToPayload, payloadToError } from "../error_payload.ts";

const ERRORS = createType([
  "string",
  "null",
  { type: "error", name: "a.Bad", fields: [{ name: "code", type: "int" }] },
]) as UnionType;

describe("errorToPayload", () => {
  it("keeps an error that the message declares", () => {
    const payload = { "a.Bad": { code: 7 } };
    assertEquals(
      errorToPayload(new RpcError("a.Bad", { code: 7 }), ERRORS),
      payload,
    );
    assertEquals(errorToPayload(payload, ERRORS), payload);
    assertEquals(errorToPayload({ string: "boom" }, ERRORS), {
      string: "boom",
    });
    assertEquals(errorToPayload(null, ERRORS), null);
    assertEquals(errorToPayload(new RpcError("null", null), ERRORS), null);
  });

  it("makes a string of everything else", () => {
    for (
      const [thrown, string] of [
        ["boom", "boom"],
        [new Error("boom"), "boom"],
        [123, "123"],
        [undefined, "undefined"],
        [{ code: 7n }, '{\n  "code": "7"\n}'],
        // Not one of the message's errors, or not a valid one.
        [new RpcError("a.Other", { code: 7 }), "a.Other"],
        [new RpcError("a.Bad", { code: "x" }), "a.Bad"],
        [new RpcError("string", 7), "7"],
        [new RpcError("null", 7), "null"],
      ]
    ) {
      assertEquals(errorToPayload(thrown, ERRORS), { string });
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
