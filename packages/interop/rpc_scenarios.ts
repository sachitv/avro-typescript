/*
 * What a client and a server of any implementation do with each other. An
 * implementation has to make a server with the handlers below, and a client.
 */

// deno-lint-ignore no-explicit-any
type Any = any;

/** An error as JSON: `{ "n.Bad": { code: 7 } }`, or `{ string: "text" }`. */
export class CallError extends Error {
  /** The error in its wrapper. */
  readonly value: unknown;

  /** Creates the error that a client of any implementation throws. */
  constructor(value: unknown) {
    super(JSON.stringify(value));
    this.value = value;
  }
}

/** A client that is connected to a server. */
export interface Client {
  /** Rejects with a `CallError` if the server responds with an error. */
  call(message: string, request: Record<string, unknown>): Promise<unknown>;
  /** Checks that the server answers. Not all implementations have it. */
  ping?(): Promise<void>;
  /** Asks the server for its protocol. Returns the JSON of that. */
  discover?(): Promise<string>;
  close(): void;
}

/** A call of a handler: the name of the message, and its parameter. */
export type HandlerCall = [name: string, parameter: unknown];

/** A server that listens on a port of 127.0.0.1. */
export interface Server {
  port: number;
  /** Each call of a handler since the last time that they were taken. */
  calls: HandlerCall[];
  close(): void;
}

const RECORD = {
  type: "record",
  name: "R",
  fields: [{ name: "a", type: "int" }, { name: "s", type: "string" }],
};
const TYPES = [
  { type: "error", name: "Bad", fields: [{ name: "code", type: "int" }] },
  RECORD,
];
const MESSAGES = {
  // Fails with `n.Bad` if `s` is "bad", and with another error if it is "boom".
  echo: {
    request: [{ name: "r", type: "R" }],
    response: "R",
    errors: ["Bad"],
  },
  // Responds after `ms` milliseconds.
  slow: { request: [{ name: "ms", type: "int" }], response: "double" },
  // No server has a handler for it.
  unhandled: { request: [], response: "null" },
  note: {
    request: [{ name: "a", type: "int" }],
    response: "null",
    "one-way": true,
  },
};

/** The protocol of the clients. */
export const PROTOCOL = {
  protocol: "P",
  namespace: "n",
  types: TYPES,
  messages: MESSAGES,
};

/** The protocols of the servers: the same, and a later version. */
export const SERVER_PROTOCOLS = {
  same: PROTOCOL,
  evolved: {
    ...PROTOCOL,
    types: [TYPES[0], {
      ...RECORD,
      fields: [RECORD.fields[1], RECORD.fields[0], {
        name: "z",
        type: "int",
        default: 9,
      }],
    }],
    messages: {
      ...MESSAGES,
      // Another number type, in the directions that the specification permits.
      slow: { request: [{ name: "ms", type: "double" }], response: "int" },
      extra: { request: [], response: "null" },
    },
  },
};

/** What a server's `echo` throws for the value "boom". */
export const SERVER_ERROR = "secret";

interface Context {
  client: Client;
  server: Server;
  /** The protocol of the server. */
  protocol: { messages: object };
  /** What a client gets for a `SERVER_ERROR`. */
  errorText: string;
}

function expectEqual(actual: unknown, expected: unknown): void {
  const [a, b] = [actual, expected].map((value) => JSON.stringify(value));
  if (a !== b) {
    throw new Error(`got ${a?.slice(0, 100)} instead of ${b?.slice(0, 100)}`);
  }
}

/** Checks that each call reached a handler once, with the right value. */
function expectCalls({ server }: Context, expected: HandlerCall[]): void {
  const calls = server.calls.splice(0).map(([name, value]) => [
    name,
    // It can be an instance of a class, with the fields in any order.
    typeof value === "object" ? pickFields(value) : value,
  ]);
  const sort = (calls: unknown[]) =>
    calls.map((call) => JSON.stringify(call)).sort();
  expectEqual(sort(calls), sort(expected));
}

function pickFields(record: unknown): Record<string, unknown> {
  const { a, s, ...others } = record as Record<string, unknown>;
  return { a, s, ...others };
}

async function expectEcho(context: Context, a: number, s: string) {
  const response = await context.client.call("echo", { r: { a, s } });
  expectEqual(pickFields(response), { a, s });
  // The record of the later version of the server has another field.
  const isLater = JSON.stringify(context.protocol).includes('"z"');
  expectCalls(context, [["echo", isLater ? { a, s, z: 9 } : { a, s }]]);
}

async function getError({ client }: Context, name: string, request: Any) {
  try {
    await client.call(name, request);
  } catch (error) {
    if (error instanceof CallError) {
      return error.value;
    }
    throw error;
  }
  throw new Error("The call did not fail.");
}

async function expectError(context: Context, s: string, expected: unknown) {
  const error = await getError(context, "echo", { r: { a: 1, s } });
  expectEqual(error, expected);
  expectEqual(context.server.calls.splice(0).length, 1);
}

/** Each of these throws if something is wrong. */
export const SCENARIOS: Record<string, (context: Context) => Promise<void>> = {
  async "calls"(context) {
    // The first needs the handshake, and the second can use its result.
    await expectEcho(context, 1, "x");
    await expectEcho(context, 2, "y");
  },
  "declared error": (context) =>
    expectError(context, "bad", { "n.Bad": { code: 7 } }),
  "other error": (context) =>
    expectError(context, "boom", { string: context.errorText }),
  async "message without a handler"(context) {
    // Each implementation has its own text.
    const error = await getError(context, "unhandled", {});
    expectEqual(Object.keys(error as Record<string, unknown>), ["string"]);
    await expectEcho(context, 1, "after");
  },
  async "ping"({ client, server }) {
    await client.ping!();
    expectEqual(server.calls, []);
  },
  async "discovery"({ client, server, protocol: definition }) {
    const { protocol, namespace, messages } = JSON.parse(
      await client.discover!(),
    );
    // Some have the namespace in the name.
    expectEqual([namespace, protocol].filter(Boolean).join("."), "n.P");
    // Those of this version of the server.
    expectEqual(Object.keys(messages), Object.keys(definition.messages));
    expectEqual(server.calls, []);
  },
  async "large message"(context) {
    // More than one frame, in implementations that have a small maximum.
    await expectEcho(context, 1, "z".repeat(1_000_000));
  },
  async "overlapping calls"(context) {
    const delays = Array.from({ length: 50 }, (_, i) => (i * 37) % 100);
    const calls = delays.map((ms) => context.client.call("slow", { ms }));
    expectEqual(await Promise.all(calls), delays);
    expectCalls(context, delays.map((ms) => ["slow", ms]));
  },
  async "many calls"(context) {
    // Serials that do not fit into 16 bits do not work with avsc.
    const numbers = Array.from({ length: 200 }, (_, i) => i);
    let count = 0;
    while (count < 70_000) {
      const calls = numbers.map((a) =>
        context.client.call("echo", { r: { a, s: "" } })
      );
      const values = await Promise.all(calls) as { a: number }[];
      expectEqual(values.map(({ a }) => a), numbers);
      count += calls.length;
    }
    expectEqual(context.server.calls.length, count);
  },
  async "one-way message"(context) {
    await context.client.call("note", { a: 5 });
    const sleep = () => new Promise((resolve) => setTimeout(resolve, 10));
    for (let i = 0; i < 20 && context.server.calls.length === 0; i++) {
      await sleep();
    }
    // Long enough for a second call, or for a response that should not come.
    for (let i = 0; i < 10; i++) {
      await sleep();
    }
    expectCalls(context, [["note", 5]]);
    await expectEcho(context, 1, "after");
  },
};
