import { assert, assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { RpcError } from "../rpc_error.ts";

describe("RpcError", () => {
  it("has the type and the value of the error", () => {
    const data = { sku: "a" };
    const error = new RpcError("org.example.NotFound", data);
    assert(error instanceof Error);
    assertEquals(error.name, "RpcError");
    assertEquals(error.type, "org.example.NotFound");
    assertEquals(error.data, data);
  });

  it("describes the error in its message", () => {
    const messageOf = (type: string, data: unknown) =>
      new RpcError(type, data).message;
    assertEquals(messageOf("string", "boom"), "boom");
    assertEquals(messageOf("a.Bad", { message: "boom" }), "a.Bad: boom");
    assertEquals(messageOf("a.Bad", { message: 1 }), "a.Bad");
    assertEquals(messageOf("a.Bad", {}), "a.Bad");
    assertEquals(messageOf("null", null), "null");
    assertEquals(messageOf("int", undefined), "int");
  });
});
