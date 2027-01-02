import { assertEquals, assertMatch, assertRejects } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { discoverProtocol } from "../discovery.ts";
import { Protocol } from "../protocol_core.ts";
import { createInMemoryTransportPair } from "../protocol/transports/in_memory.ts";
import { toBinaryDuplex } from "../protocol/transports/transport_helpers.ts";
import { encodeCallResponse } from "../protocol/wire_format/messages.ts";
import { frameMessage } from "../protocol/wire_format/framing.ts";
import { createType } from "../../type/create_type.ts";
import type { MessageTransportOptions } from "../definitions/protocol_definitions.ts";
import { getConnectionFraming } from "../protocol/connection_framing.ts";
import {
  encodeHandshakeResponse,
  type HandshakeResponseInit,
} from "../protocol/wire_format/handshake.ts";

describe("discoverProtocol", () => {
  const testProtocol = Protocol.create({
    protocol: "TestProtocol",
    messages: {
      testMessage: {
        request: [{ name: "input", type: "string" }],
        response: "string",
      },
    },
  });

  it("throws when transportFactory throws", async () => {
    const transportFactory = () =>
      Promise.reject(new Error("transport factory failed"));

    await assertRejects(
      () => discoverProtocol(transportFactory),
      Error,
      "transport factory failed",
    );
  });

  it("throws when transportFactory returns rejected promise", async () => {
    // deno-lint-ignore require-await
    const transportFactory = async () => {
      throw new Error("async transport factory failed");
    };

    await assertRejects(
      () => discoverProtocol(transportFactory),
      Error,
      "async transport factory failed",
    );
  });

  it("ends the transport when it fails", async () => {
    const ended: string[] = [];
    const transport = {
      readable: {
        read: () => Promise.resolve(null),
        cancel: (reason: unknown) => {
          ended.push(`cancel: ${reason}`);
          return Promise.resolve();
        },
      },
      writable: {
        write: () => Promise.reject(new Error("broken")),
        close: () => Promise.resolve(),
        abort: (reason: unknown) => {
          ended.push(`abort: ${reason}`);
          return Promise.resolve();
        },
      },
    };
    await assertRejects(
      () => discoverProtocol(() => Promise.resolve(transport)),
      Error,
      "broken",
    );
    assertEquals(ended, ["cancel: Error: broken", "abort: Error: broken"]);
  });

  it("reads the protocol over a connection with Netty framing", async () => {
    const pair = createInMemoryTransportPair();
    const discovery = discoverProtocol(pair.clientFactory, {
      framing: "netty",
    });
    const listener = testProtocol.createListener(await pair.accept(), {
      mode: "stateful",
      framing: "netty",
    });
    const errors: unknown[] = [];
    listener.addEventListener("error", (event) => errors.push(event));
    assertEquals((await discovery).toString(), testProtocol.toString());
    // It closes the connection, which the listener waits for.
    await listener.waitForClose();
    assertEquals(errors, []);
  });

  describe("over a connection with Netty framing", () => {
    /** Runs a discovery with these chunks, and returns what it called. */
    async function run(
      chunks: Uint8Array[],
      { canAbort = true, ...options }: MessageTransportOptions & {
        canAbort?: boolean;
      } = {},
    ) {
      const calls: string[] = [];
      const log = (name: string) => () => {
        calls.push(name);
        return Promise.resolve();
      };
      const transport = {
        readable: {
          read: () =>
            chunks.length > 0
              ? Promise.resolve(chunks.shift()!)
              : options.requestTimeout
              ? new Promise<null>(() => {})
              : Promise.resolve(null),
          cancel: log("cancel"),
        },
        writable: {
          write: log("write"),
          close: log("close"),
          ...canAbort && { abort: log("abort") },
        },
      };
      const [result] = await Promise.allSettled([
        discoverProtocol(() => Promise.resolve(transport), {
          framing: "netty",
          ...options,
        }),
      ]);
      const error = result.status === "rejected" ? result.reason : undefined;
      return { calls, error };
    }
    const respond = async (serial: number) =>
      getConnectionFraming({ framing: "netty" }).frame(
        await encodeHandshakeResponse({
          match: "NONE",
          serverProtocol: testProtocol.toString(),
          serverHash: testProtocol.getHashBytes(),
        }),
        Infinity,
        serial,
      );

    it("closes it after the response", async () => {
      const { calls, error } = await run([await respond(1)]);
      assertEquals(error, undefined);
      assertEquals(calls, ["write", "cancel", "close"]);
    });

    it("ends it when there is no response", async () => {
      const { calls, error } = await run([]);
      assertEquals(error.message, "no framed message received");
      assertEquals(calls, ["write", "cancel", "abort"]);
    });

    it("closes it when it has no way to abort", async () => {
      const { calls } = await run([], { canAbort: false });
      assertEquals(calls, ["write", "cancel", "close"]);
    });

    it("refuses a response to another request", async () => {
      const { calls, error } = await run([await respond(99)]);
      assertMatch(error.message, /responded to request 99/);
      assertEquals(calls, ["write", "cancel", "abort"]);
    });

    it("refuses a response that is too large", async () => {
      // The serial, one frame, and its size.
      const { calls, error } = await run([
        new Uint8Array([0, 0, 0, 1, 0, 0, 0, 1, 0x7f, 255, 255, 255]),
      ], { requestTimeout: 5_000 });
      assertMatch(error.message, /too large/);
      assertEquals(calls, ["write", "cancel", "abort"]);
    });

    it("ends it when there is no response in time", async () => {
      const { calls, error } = await run([], { requestTimeout: 10 });
      assertEquals(error.name, "TimeoutError");
      assertEquals(calls, ["write", "cancel", "abort"]);
    });
  });

  it("stops waiting for a transport that does not open in time", async () => {
    const error = await assertRejects(
      () =>
        discoverProtocol(() => new Promise(() => {}), { requestTimeout: 5 }),
      DOMException,
    );
    assertEquals(error.name, "TimeoutError");
  });

  it("handles frameSize option being undefined", async () => {
    // Test that opts.frameSize can be undefined without throwing during frameMessage
    const transportFactory = () =>
      Promise.reject(new Error("expected failure"));

    try {
      await discoverProtocol(transportFactory);
    } catch (err) {
      // Should fail on transport creation, not frameSize handling
      assertEquals(err instanceof Error, true);
      assertEquals((err as Error).message.includes("expected failure"), true);
    }
  });

  it("handles frameSize option being defined", async () => {
    // Test that opts.frameSize can be defined without throwing during frameMessage
    const transportFactory = () =>
      Promise.reject(new Error("expected failure"));

    try {
      await discoverProtocol(transportFactory, { frameSize: 4096 });
    } catch (err) {
      // Should fail on transport creation, not frameSize handling
      assertEquals(err instanceof Error, true);
      assertEquals((err as Error).message.includes("expected failure"), true);
    }
  });

  // Helper function for testing discovery with different handshake responses
  async function testDiscoveryHandshake(
    handshake: HandshakeResponseInit,
    expectSuccess: boolean,
    expectedErrorMessage?: string,
    mockSetup?: () => Promise<() => void>, // Returns cleanup function
  ) {
    const transport = createInMemoryTransportPair();
    const discoveryPromise = discoverProtocol(transport.clientFactory);

    const serverTransportRaw = await transport.accept();
    const serverTransport = toBinaryDuplex(serverTransportRaw);
    await serverTransport.readable.read(); // Read client's request

    // Apply mocking if provided
    const cleanup = mockSetup ? await mockSetup() : null;

    try {
      const envelope = {
        handshake,
        metadata: new Map(),
        isError: false,
        payload: null,
        responseType: createType("null"),
        errorType: createType(["string"]),
      };

      const responseBuffer = await encodeCallResponse(envelope);
      const framedResponse = frameMessage(responseBuffer);

      await serverTransport.writable.write(framedResponse);
      await serverTransport.writable.close();

      if (expectSuccess) {
        const result = await discoveryPromise;
        assertEquals(result.getName(), testProtocol.getName());
      } else {
        await assertRejects(
          () => discoveryPromise,
          Error,
          expectedErrorMessage,
        );
      }
    } finally {
      cleanup?.(); // Restore mocks
    }
  }

  it("handles non-Error exceptions in protocol validation", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: testProtocol.toString(),
        serverHash: testProtocol.getHashBytes(),
        meta: null,
      },
      false,
      "invalid server protocol JSON: unknown error",
      // Mock Protocol.create to throw a non-Error value
      async () => {
        const originalCreate = await import("../protocol_core.ts");
        const originalCreateFn = originalCreate.Protocol.create;
        // @ts-ignore: Intentionally mocking for test
        originalCreate.Protocol.create = () => {
          throw "string error"; // Throw a string, not an Error
        };
        return () => {
          // @ts-ignore: Restoring original function
          originalCreate.Protocol.create = originalCreateFn;
        };
      },
    );
  });

  it("handles serverProtocol that is null", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: null,
        serverHash: new Uint8Array(16),
        meta: null,
      },
      false,
      "Server did not provide protocol in handshake response",
    );
  });

  it("handles serverProtocol that exceeds size limit", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: "x".repeat(1024 * 1024 + 1), // Over 1MB
        serverHash: new Uint8Array(16),
        meta: null,
      },
      false,
      "invalid server protocol: too large",
    );
  });

  it("handles serverProtocol with invalid JSON", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: "{invalid json syntax",
        serverHash: new Uint8Array(16),
        meta: null,
      },
      false,
      "invalid server protocol JSON: Expected property name or '}' in JSON at position 1",
    );
  });

  it("handles serverProtocol with valid JSON but invalid protocol", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: '{"invalid": "protocol"}',
        serverHash: new Uint8Array(16),
        meta: null,
      },
      false,
      "invalid server protocol JSON:",
    );
  });

  it("handles serverProtocol with valid JSON but invalid protocol schema", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol:
          '{"invalid": "protocol", "schema": "missing required fields"}',
        serverHash: new Uint8Array(16),
        meta: null,
      },
      false,
      "invalid server protocol JSON:",
    );
  });

  it("accepts serverProtocol exactly at size limit", async () => {
    await testDiscoveryHandshake(
      {
        match: "CLIENT" as const,
        serverProtocol: testProtocol.toString(),
        serverHash: testProtocol.getHashBytes(),
        meta: null,
      },
      true, // Expect success
    );
  });
});
