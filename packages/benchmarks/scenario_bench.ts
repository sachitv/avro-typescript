/**
 * Benchmarks of common uses that the other files leave out: messages that arrive
 * as a Node.js `Buffer`, reading with a newer schema, and files with "deflate".
 *
 * Every case is run once and its result checked before it is timed, so that a
 * library which skips the work does not look fast. The timed runs are not checked,
 * as that would add to their time.
 */
import { assertEquals } from "jsr:@std/assert@^1.0.0";
import { Buffer } from "node:buffer";
import { once } from "node:events";
import type { Duplex } from "node:stream";
import avrojs from "npm:avro-js@1.12.1";
import avsc from "npm:avsc@5.7.9";
import {
  AvroReader,
  AvroWriter,
  createType,
  RecordResolverCache,
  SyncAvroReader,
  SyncAvroWriter,
  SyncReadableTap,
} from "../../src/mod.ts";
import type { SchemaLike } from "../../src/type/create_type.ts";
import type { BenchmarkLibrary } from "./library_targets.ts";

type AvscSchema = Parameters<typeof avsc.Type.forSchema>[0];
type AvroJsSchema = Parameters<typeof avrojs.parse>[0];

/**
 * Registers each case, after checking that what it returns, or what `inspect`
 * makes of that, is `expected`. `inspect` is not part of the time.
 */
async function benchmark<T>(
  scenario: string,
  expected: unknown,
  cases: [BenchmarkLibrary, () => T | Promise<T>][],
  inspect: (result: T) => unknown = (result) => result,
): Promise<void> {
  for (const [library, fn] of cases) {
    const result = fn();
    assertEquals(
      await inspect(await result),
      expected,
      `${scenario} (${library})`,
    );
    Deno.bench({
      name: `${scenario} (${library})`,
      group: scenario,
      baseline: library === "avro-typescript",
      // `Deno.bench` only waits for functions that are declared `async`. The
      // others are not wrapped, which would add to their time.
      fn: result instanceof Promise
        ? async () => {
          await fn();
        }
        : fn as () => void,
    });
  }
}

// --- Messages in a Buffer ----------------------------------------------------

const MESSAGE_SCHEMA: SchemaLike = {
  type: "record",
  name: "Message",
  fields: [
    { name: "id", type: "int" },
    { name: "name", type: "string" },
    { name: "payload", type: "bytes" },
  ],
};
{
  const type = createType(MESSAGE_SCHEMA);
  const avscType = avsc.Type.forSchema(MESSAGE_SCHEMA as AvscSchema);
  const avroJsType = avrojs.parse(MESSAGE_SCHEMA as AvroJsSchema);
  const message = {
    id: 12345,
    name: "benchmark test record",
    payload: Buffer.alloc(64, 7),
  };
  const headerSize = 5;
  const encoded = new Uint8Array(type.toSyncBuffer(message));
  // As clients of message brokers give them: a view of a larger buffer, with a
  // header in front.
  const frame = Buffer.concat([Buffer.alloc(headerSize), encoded]);
  const { id } = message;

  await benchmark("read a message from a Buffer", id, [
    ["avro-typescript", () => {
      // `fromSyncBuffer` needs an ArrayBuffer with just the message, so users
      // have to make this copy, and it belongs in the time.
      const copy = new Uint8Array(frame.subarray(headerSize)).buffer;
      return (type.fromSyncBuffer(copy) as { id: number }).id;
    }],
    ["avsc", () => avscType.fromBuffer(frame.subarray(headerSize)).id],
    ["avro-js", () => avroJsType.fromBuffer(frame.subarray(headerSize)).id],
  ]);
  await benchmark("write a message with a Buffer in it", encoded.length, [
    ["avro-typescript", () => type.toSyncBuffer(message).byteLength],
    ["avsc", () => avscType.toBuffer(message).length],
    ["avro-js", () => avroJsType.toBuffer(message).length],
  ]);
}

// --- Schema evolution --------------------------------------------------------

{
  const record = (fields: Record<string, unknown>[]): SchemaLike => ({
    type: "array",
    items: { type: "record", name: "User", fields },
  } as SchemaLike);
  const writerSchema = record([
    { name: "id", type: "int" },
    { name: "removed", type: "string" },
    { name: "score", type: "float" },
    { name: "name", type: "string" },
  ]);
  // One field is gone, two are wider, one is new, and the order is different.
  const readerSchema = record([
    { name: "name", type: "string" },
    { name: "id", type: "double" },
    { name: "score", type: "double" },
    { name: "added", type: "int", default: 7 },
  ]);
  const users = Array.from({ length: 1000 }, (_, i) => ({
    id: i,
    removed: "not in the new schema",
    score: i / 4,
    name: `user-${i}`,
  }));

  const writer = createType(writerSchema);
  const resolver = createType(readerSchema).createResolver(writer);
  const encoded = writer.toSyncBuffer(users);
  const nodeEncoded = Buffer.from(encoded);

  const avscType = avsc.Type.forSchema(readerSchema as AvscSchema);
  const avscResolver = avscType.createResolver(
    avsc.Type.forSchema(writerSchema as AvscSchema),
  );
  const avroJsType = avrojs.parse(readerSchema as AvroJsSchema);
  const avroJsResolver = avroJsType.createResolver(
    avrojs.parse(writerSchema as AvroJsSchema),
  );

  const summary = (value: unknown) => {
    const read = value as { id: number; score: number; added: number }[];
    const { id, score, added } = read[999]!;
    return id + score + added;
  };
  await benchmark("read 1000 records with a newer schema", 999 * 1.25 + 7, [
    [
      "avro-typescript",
      () => summary(resolver.readSync(new SyncReadableTap(encoded))),
    ],
    ["avsc", () => summary(avscType.fromBuffer(nodeEncoded, avscResolver))],
    [
      "avro-js",
      () => summary(avroJsType.fromBuffer(nodeEncoded, avroJsResolver)),
    ],
  ]);
}

// --- Schema evolution with another namespace ---------------------------------

{
  // avro-js cannot ignore namespaces, so its reader has the writer's full names
  // as aliases. That gives the same values, and is what its users have to do.
  const users = (namespace: string, id: string, aliasOf?: string) => {
    const named = (name: string) => ({
      name: `${namespace}.${name}`,
      ...(aliasOf === undefined ? {} : { aliases: [`${aliasOf}.${name}`] }),
    });
    return {
      type: "array",
      items: {
        type: "record",
        ...named("User"),
        fields: [
          { name: "id", type: id },
          {
            name: "kind",
            type: { type: "enum", ...named("Kind"), symbols: ["X", "Y"] },
          },
          { name: "hash", type: { type: "fixed", ...named("Hash"), size: 4 } },
          {
            name: "address",
            type: ["null", {
              type: "record",
              ...named("Address"),
              fields: [{ name: "city", type: "string" }],
            }],
          },
        ],
      },
    } as SchemaLike;
  };
  const writerSchema = users("old", "int");
  const readerSchema = users("new", "double");
  const aliasedSchema = users("new", "double", "old");

  const writer = createType(writerSchema);
  const reader = createType(readerSchema);
  const makeResolver = () =>
    reader.createResolver(
      writer,
      new RecordResolverCache({ ignoreNamespaces: true }),
    );

  const avscWriter = avsc.Type.forSchema(writerSchema as AvscSchema);
  // Wrapped unions, as in the other two libraries.
  const avscReader = avsc.Type.forSchema(readerSchema as AvscSchema, {
    wrapUnions: true,
  });
  const makeAvscResolver = () =>
    avscReader.createResolver(avscWriter, { ignoreNamespaces: true });

  const avroJsWriter = avrojs.parse(writerSchema as AvroJsSchema);
  const avroJsReader = avrojs.parse(aliasedSchema as AvroJsSchema);
  const makeAvroJsResolver = () => avroJsReader.createResolver(avroJsWriter);

  const encoded = writer.toSyncBuffer(
    Array.from({ length: 1000 }, (_, i) => ({
      id: i,
      kind: i % 2 ? "Y" : "X",
      hash: new Uint8Array([1, 2, 3, i % 256]),
      address: i % 4 ? { "old.Address": { city: `city-${i}` } } : null,
    })),
  );
  const bytes = new Uint8Array(encoded);
  const nodeEncoded = Buffer.from(encoded);

  const resolver = makeResolver();
  const avscResolver = makeAvscResolver();
  const avroJsResolver = makeAvroJsResolver();
  const readers: [BenchmarkLibrary, () => unknown][] = [
    ["avro-typescript", () => resolver.fromBytes(bytes)],
    ["avsc", () => avscReader.fromBuffer(nodeEncoded, avscResolver)],
    ["avro-js", () => avroJsReader.fromBuffer(nodeEncoded, avroJsResolver)],
  ];

  // The libraries differ in the class of fixed values.
  const plain = (result: unknown) =>
    // deno-lint-ignore no-explicit-any
    (result as any[]).map(({ id, kind, hash, address }) => ({
      id,
      kind,
      hash: [...hash],
      city: address?.["new.Address"].city ?? null,
    }));
  const expected = Array.from({ length: 1000 }, (_, i) => ({
    id: i,
    kind: i % 2 ? "Y" : "X",
    hash: [1, 2, 3, i % 256],
    city: i % 4 ? `city-${i}` : null,
  }));

  await benchmark(
    "read 1000 records written in another namespace",
    expected,
    readers,
    plain,
  );
  await benchmark<unknown>(
    "make a resolver for another namespace",
    true,
    [
      ["avro-typescript", makeResolver],
      ["avsc", makeAvscResolver],
      ["avro-js", makeAvroJsResolver],
    ],
    (result) => typeof result === "object" && result !== null,
  );
}

// --- Files with "deflate" ----------------------------------------------------

{
  const schema: SchemaLike = {
    type: "record",
    name: "LogLine",
    fields: [
      { name: "id", type: "int" },
      { name: "level", type: "string" },
      { name: "service", type: "string" },
      { name: "latencyMs", type: "double" },
    ],
  };
  const count = 10_000;
  const lines = Array.from({ length: count }, (_, i) => ({
    id: i,
    level: i % 10 === 0 ? "WARN" : "INFO",
    service: `service-${i % 16}`,
    latencyMs: (i % 250) * 0.75,
  }));

  /** In memory, as the time that a disk takes varies. */
  async function write(): Promise<Uint8Array[]> {
    const chunks: Uint8Array[] = [];
    const writer = AvroWriter.toStream(
      new WritableStream({ write: (chunk) => void chunks.push(chunk) }),
      { schema, codec: "deflate" },
    );
    for (const line of lines) await writer.append(line);
    await writer.close();
    return chunks;
  }

  function writeSync(): Uint8Array[] {
    const chunks: Uint8Array[] = [];
    const writer = SyncAvroWriter.toStream({
      writeBytes: (chunk) => void chunks.push(new Uint8Array(chunk)),
      writeBytesFrom: (chunk, offset, length) =>
        void chunks.push(
          new Uint8Array(chunk.subarray(offset, offset + length)),
        ),
      close: () => {},
    }, { schema, codec: "deflate" });
    for (const line of lines) writer.append(line);
    writer.close();
    return chunks;
  }

  async function writeWithNodeEncoder(encoder: Duplex): Promise<Uint8Array[]> {
    const chunks: Uint8Array[] = [];
    encoder.on("data", (chunk: Buffer) => chunks.push(chunk));
    const ended = new Promise((resolve, reject) => {
      encoder.once("end", resolve);
      encoder.once("error", reject);
    });
    const writeLines = async () => {
      for (const line of lines) {
        if (!encoder.write(line)) await once(encoder, "drain");
      }
      encoder.end();
    };
    await Promise.all([ended, writeLines()]);
    return chunks;
  }

  const newAvscEncoder = () =>
    new avsc.streams.BlockEncoder(schema as AvscSchema, { codec: "deflate" });
  const newAvroJsEncoder = () =>
    new avrojs.streams.BlockEncoder(schema, { codec: "deflate" });

  const file = Buffer.concat(await write());
  const bytes = new Uint8Array(file);

  async function countRecords(records: AsyncIterable<unknown>) {
    let n = 0;
    for await (const _ of records) n++;
    return n;
  }
  function countWithNodeDecoder(decoder: Duplex): Promise<number> {
    decoder.end(file);
    return countRecords(decoder);
  }

  await benchmark(`read a "deflate" file, async`, count, [
    [
      "avro-typescript",
      () => countRecords(AvroReader.fromBuffer(bytes).iterRecords()),
    ],
    ["avsc", () => countWithNodeDecoder(new avsc.streams.BlockDecoder())],
    ["avro-js", () => countWithNodeDecoder(new avrojs.streams.BlockDecoder())],
  ]);

  const readBack = async (chunks: Uint8Array[]): Promise<unknown[]> => {
    const file = new Uint8Array(Buffer.concat(chunks));
    const records: unknown[] = [];
    for await (const record of AvroReader.fromBuffer(file).iterRecords()) {
      records.push(record);
    }
    return records;
  };
  // avro-typescript writes to a WritableStream, and the other libraries to a
  // Node.js stream, as those are what each supports. That difference is part of
  // the result.
  await benchmark(`write a "deflate" file, async`, lines, [
    ["avro-typescript", write],
    ["avsc", () => writeWithNodeEncoder(newAvscEncoder())],
    ["avro-js", () => writeWithNodeEncoder(newAvroJsEncoder())],
  ], readBack);

  // The other libraries have no synchronous form of this.
  await benchmark(`read a "deflate" file, sync`, count, [
    ["avro-typescript", () => {
      let n = 0;
      for (const _ of SyncAvroReader.fromBuffer(bytes).iterRecords()) n++;
      return n;
    }],
  ]);
  await benchmark(`write a "deflate" file, sync`, lines, [
    ["avro-typescript", writeSync],
  ], readBack);
}
