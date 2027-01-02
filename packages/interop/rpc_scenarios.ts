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

/** How an implementation has the values that differ between them. */
export interface Values {
  long(value: number): unknown;
  bytes(value: number[]): unknown;
  map(entries: Record<string, unknown>): unknown;
  /** The value of a union, and the name of its branch. */
  union(branch: string, value: unknown): unknown;
}

/** A client that is connected to a server. */
export interface Client {
  values: Values;
  /** Rejects with a `CallError` if the server responds with an error. */
  call(message: string, request: Record<string, unknown>): Promise<unknown>;
  /** Checks that the server answers. Not all implementations have it. */
  ping?(): Promise<void>;
  /** Asks the server for its protocol. Returns the JSON of that. */
  discover?(): Promise<string>;
  close(): void | Promise<void>;
}

/** A call of a handler: the name of the message, and its parameter. */
export type HandlerCall = [name: string, parameter: unknown];

/** A server that listens on a port of this computer. */
export interface Server {
  port: number;
  values: Values;
  /** Returns each call of a handler since the last time. */
  takeCalls(): Promise<HandlerCall[]>;
  close(): void | Promise<void>;
}

const RECORD = {
  type: "record",
  name: "R",
  fields: [{ name: "a", type: "int" }, { name: "s", type: "string" }],
};
/** Every type of Avro. avro-js cannot have a field with the name `null`. */
const ALL = {
  type: "record",
  name: "All",
  fields: [
    { name: "null_", type: "null" },
    { name: "boolean_", type: "boolean" },
    { name: "int_", type: "int" },
    { name: "long_", type: "long" },
    { name: "float_", type: "float" },
    { name: "double_", type: "double" },
    { name: "bytes_", type: "bytes" },
    { name: "string_", type: "string" },
    { name: "enum_", type: { type: "enum", name: "E", symbols: ["X", "Y"] } },
    { name: "fixed_", type: { type: "fixed", name: "F", size: 3 } },
    { name: "array_", type: { type: "array", items: "long" } },
    { name: "map_", type: { type: "map", values: "bytes" } },
    { name: "union_", type: ["null", "string", "int"] },
    {
      name: "record_",
      type: {
        type: "record",
        name: "Inner",
        fields: [{ name: "a", type: "int" }],
      },
    },
  ],
};
const TYPES = [
  { type: "error", name: "Bad", fields: [{ name: "code", type: "int" }] },
  RECORD,
  ALL,
];
const MESSAGES = {
  // Fails with `n.Bad` if `s` is "bad", and with another error if it is "boom".
  echo: {
    request: [{ name: "r", type: "R" }],
    response: "R",
    errors: ["Bad"],
  },
  // Responds with its parameter.
  all: { request: [{ name: "r", type: "All" }], response: "All" },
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
    }, ALL],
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
async function expectCalls(
  { server }: Context,
  expected: HandlerCall[],
): Promise<void> {
  const calls = (await server.takeCalls()).map(([name, value]) => [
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
  await expectCalls(context, [["echo", isLater ? { a, s, z: 9 } : { a, s }]]);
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
  expectEqual((await context.server.takeCalls()).length, 1);
}

/** Returns a record of the type `All`, as an implementation has it. */
function createAll({ long, bytes, map, union }: Values) {
  return {
    null_: null,
    boolean_: true,
    int_: -(2 ** 31),
    // avro-js reads smaller ones with the wrong sign.
    long_: long(-(2 ** 52)),
    float_: 1.5,
    double_: -1e300,
    bytes_: bytes(Array.from({ length: 256 }, (_, i) => i)),
    string_: "\u{1F600} \u0000 \u00e9",
    enum_: "Y",
    fixed_: bytes([0, 128, 255]),
    array_: [long(0), long(-1), long(2 ** 40)],
    map_: map({ "": bytes([]), "\u00e9": bytes([255]) }),
    union_: union("int", 7),
    record_: { a: 1 },
  };
}

/** Returns a value that can be compared as JSON. */
function toPlain(value: unknown): unknown {
  if (typeof value === "bigint") {
    return Number(value);
  }
  if (value instanceof Uint8Array || Array.isArray(value)) {
    return Array.from(value, toPlain);
  }
  if (typeof value === "object" && value !== null) {
    const entries = value instanceof Map ? [...value] : Object.entries(value);
    return Object.fromEntries(entries.map(([key, v]) => [key, toPlain(v)]));
  }
  return value;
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
    expectEqual(await server.takeCalls(), []);
  },
  async "discovery"({ client, server, protocol: definition }) {
    const { protocol, namespace, messages } = JSON.parse(
      await client.discover!(),
    );
    // Some have the namespace in the name.
    expectEqual([namespace, protocol].filter(Boolean).join("."), "n.P");
    // Those of this version of the server.
    expectEqual(Object.keys(messages), Object.keys(definition.messages));
    expectEqual(await server.takeCalls(), []);
  },
  async "every type"({ client, server }) {
    const response = await client.call("all", { r: createAll(client.values) });
    expectEqual(toPlain(response), toPlain(createAll(client.values)));
    const calls = await server.takeCalls();
    expectEqual(toPlain(calls), [["all", toPlain(createAll(server.values))]]);
  },
  async "large message"(context) {
    // More than one frame, in implementations that have a small maximum.
    await expectEcho(context, 1, "z".repeat(1_000_000));
  },
  async "overlapping calls"(context) {
    // With Apache's server for Java this takes the sum of these, 2.4 seconds, as
    // it handles the calls of a connection one after another. Shorter delays
    // would not show that the responses can come in another order.
    const delays = Array.from({ length: 50 }, (_, i) => (i * 37) % 100);
    const calls = delays.map((ms) => context.client.call("slow", { ms }));
    expectEqual(await Promise.all(calls), delays);
    await expectCalls(context, delays.map((ms) => ["slow", ms]));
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
    expectEqual((await context.server.takeCalls()).length, count);
  },
  async "one-way message"(context) {
    await context.client.call("note", { a: 5 });
    const sleep = () => new Promise((resolve) => setTimeout(resolve, 10));
    // Long enough for a second call, or for a response that should not come.
    // Nothing tells when that is over, so this cannot end sooner.
    for (let i = 0; i < 30; i++) {
      await sleep();
    }
    await expectCalls(context, [["note", 5]]);
    await expectEcho(context, 1, "after");
  },
};
