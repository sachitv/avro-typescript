import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { getCodegen, registerCodegen } from "../codegen.ts";

// `deno task test:codegen` turns it on before it runs any test.
registerCodegen(undefined);

// By the name that users import, so that this also tests the exports of the
// package. It is imported here, and not above, to see what importing it does.
const {
  AvroReader,
  AvroWriter,
  createType,
  SyncAvroReader,
  SyncAvroWriter,
} = await import("@sachitv/avro-typescript/no-codegen");

const SCHEMA = {
  type: "record",
  name: "User",
  fields: [
    { name: "id", type: "long" },
    { name: "email", type: ["null", "string"] },
    {
      name: "address",
      type: {
        type: "record",
        name: "Address",
        fields: [{ name: "city", type: "string" }],
      },
    },
  ],
} as const;

const NEWER_SCHEMA = {
  type: "record",
  name: "User",
  fields: [
    { name: "email", type: ["null", "string"] },
    { name: "id", type: "long" },
    { name: "active", type: "boolean", default: true },
  ],
} as const;

const USERS = [
  { id: 1n, email: null, address: { city: "Pune" } },
  { id: 2n, email: { string: "b@example.com" }, address: { city: "Oslo" } },
];

const NEWER_USERS = [
  { email: null, id: 1n, active: true },
  { email: { string: "b@example.com" }, id: 2n, active: true },
];

describe("the no-codegen entry point", () => {
  it("does not turn code generation on", () => {
    assertEquals(getCodegen(), undefined);
  });

  it("writes and reads values", async () => {
    const type = createType(SCHEMA);
    for (const user of USERS) {
      assertEquals(type.fromSyncBuffer(type.toSyncBuffer(user)), user);
      assertEquals(await type.fromBuffer(await type.toBuffer(user)), user);
    }
  });

  it("refuses values that do not fit the schema", () => {
    const user = { ...USERS[0], id: "1" };
    assertThrows(() => createType(SCHEMA).toSyncBuffer(user), Error, "id");
  });

  it("writes files, and reads them with the same and a newer schema", async () => {
    const chunks: Uint8Array[] = [];
    const writer = AvroWriter.toStream(
      new WritableStream<Uint8Array>({
        write: (chunk) => void chunks.push(chunk.slice()),
      }),
      { schema: SCHEMA },
    );
    for (const user of USERS) await writer.append(user);
    await writer.close();

    const syncChunks: Uint8Array[] = [];
    const syncWriter = SyncAvroWriter.toStream({
      writeBytes: (chunk) => void syncChunks.push(chunk.slice()),
      writeBytesFrom: (chunk, offset, length) =>
        void syncChunks.push(chunk.slice(offset, offset + length)),
      close: () => {},
    }, { schema: SCHEMA });
    for (const user of USERS) syncWriter.append(user);
    syncWriter.close();

    for (const written of [chunks, syncChunks]) {
      const bytes = new Uint8Array(written.flatMap((chunk) => [...chunk]));
      for (
        const [options, expected] of [
          [{}, USERS],
          [{ readerSchema: NEWER_SCHEMA }, NEWER_USERS],
        ] as const
      ) {
        assertEquals(
          await Array.fromAsync(
            AvroReader.fromBuffer(bytes, options).iterRecords(),
          ),
          expected,
        );
        assertEquals(
          [...SyncAvroReader.fromBuffer(bytes, options).iterRecords()],
          expected,
        );
      }
    }
  });
});
