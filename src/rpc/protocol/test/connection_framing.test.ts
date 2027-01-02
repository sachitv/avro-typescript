import { assert, assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import type { MessageTransportOptions } from "../../definitions/protocol_definitions.ts";
import {
  getConnectionFraming,
  requireStandardFraming,
} from "../connection_framing.ts";

describe("getConnectionFraming", () => {
  it("reads what it writes", () => {
    const payload = Uint8Array.of(1, 2, 3);
    for (
      const [framing, size, message] of [
        [undefined, 15, { payload }],
        ["standard", 15, { payload }],
        ["netty", 15, { payload, serial: 7 }],
      ] as const
    ) {
      const { createAssembler, frame } = getConnectionFraming({ framing });
      const framed = frame(payload, 2, 7);
      assertEquals(framed.length, size);
      const assembler = createAssembler();
      assertEquals(assembler.push(framed.subarray(0, 14)), []);
      assert(assembler.isPending);
      assertEquals(assembler.pendingSize, 3);
      assertEquals(assembler.push(framed.subarray(14)), [message]);
      assert(!assembler.isPending);
      assertEquals(assembler.pendingSize, 0);
    }
  });

  it("does not know other framings", () => {
    const options = { framing: "Netty" } as unknown as MessageTransportOptions;
    assertThrows(
      () => getConnectionFraming(options),
      Error,
      "unknown framing: Netty",
    );
  });
});

describe("requireStandardFraming", () => {
  it("refuses only other framings", () => {
    requireStandardFraming({});
    requireStandardFraming({ framing: "standard" });
    assertThrows(
      () => requireStandardFraming({ framing: "netty" }),
      Error,
      'The framing "netty" needs a connection that stays open.',
    );
  });
});
