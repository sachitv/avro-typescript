import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { PING } from "../helpers.ts";
import { NullType } from "../../../schemas/primitive/null_type.ts";
import { ReadableTap } from "../../../serialization/tap.ts";

describe("PING", () => {
  it("is a request without a message or a value", async () => {
    assertEquals(PING.messageName, "");
    assertEquals(PING.request, null);
    assertEquals(PING.requestType instanceof NullType, true);
    assertEquals(PING.requestType.toJSON(), "null");
    assertEquals(
      await PING.requestType.read(new ReadableTap(new ArrayBuffer(0))),
      null,
    );
    assertEquals(
      new Uint8Array(await PING.requestType.toBuffer(null)),
      new Uint8Array(0),
    );
  });
});
