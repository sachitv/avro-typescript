import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../../avro_reader.ts";
import { AvroWriter } from "../../avro_writer.ts";
import { MapType } from "../../schemas/complex/map_type.ts";
import { IntType } from "../../schemas/primitive/int_type.ts";
import { StringType } from "../../schemas/primitive/string_type.ts";
import { parseSchema } from "../container/internal/header_sections.ts";
import { ReadableTap } from "../tap.ts";
import { SyncReadableTap } from "../tap_sync.ts";
import { encode } from "../text_encoding.ts";

/** U+FEFF is a byte order mark at the start of a text, but also a character. */
const MARK = "\uFEFF";

describe("a string that starts with U+FEFF", () => {
  const type = new StringType();
  const text = `${MARK}id`;

  it("is read back whole from a buffer", () => {
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(text)), text);
  });

  it("is read back whole from a sync tap", () => {
    const tap = new SyncReadableTap(type.toSyncBuffer(text));
    assertEquals(type.readSync(tap), text);
  });

  it("is read back whole from an async tap", async () => {
    const tap = new ReadableTap(type.toSyncBuffer(text));
    assertEquals(await type.read(tap), text);
  });

  it("is read back whole when it is long", () => {
    const long = MARK + "a".repeat(1000);
    assertEquals(type.fromSyncBuffer(type.toSyncBuffer(long)), long);
  });

  it("stays a separate map key", () => {
    const map = new MapType({ values: new IntType() });
    const value = new Map([[`${MARK}a`, 1], ["a", 2]]);
    assertEquals(map.fromSyncBuffer(map.toSyncBuffer(value)), value);
  });

  it("stays a separate metadata key in a file", async () => {
    const chunks: Uint8Array<ArrayBuffer>[] = [];
    const writer = AvroWriter.toStream(
      new WritableStream<Uint8Array>({
        write(chunk) {
          chunks.push(chunk.slice());
        },
      }),
      { schema: "int", metadata: { [`${MARK}key`]: "1", key: "2" } },
    );
    await writer.close();

    const header = await AvroReader.fromBlob(new Blob(chunks)).getHeader();
    const decoder = new TextDecoder();
    assertEquals(decoder.decode(header.meta.get(`${MARK}key`)), "1");
    assertEquals(decoder.decode(header.meta.get("key")), "2");
  });
});

describe("a schema that starts with a byte order mark", () => {
  it("is still read from a file header", () => {
    const meta = new Map([["avro.schema", encode(`${MARK}"int"`)]]);
    assertEquals(parseSchema(meta), "int");
  });
});
