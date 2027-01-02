import {
  assertEquals,
  assertInstanceOf,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import {
  AvroReader,
  AvroWriter,
  createType,
  InMemoryReadableBuffer,
  InMemoryWritableBuffer,
  type IReadableBuffer,
  ReadableTap,
  ReadBufferError,
  SyncAvroReader,
  SyncInMemoryWritableBuffer,
  SyncReadableTap,
  WriteBufferError,
} from "../mod.ts";
import * as noCodegen from "../mod_no_codegen.ts";

/** A file whose only record says that it is longer than its block. */
async function makeDamagedFile(): Promise<Uint8Array> {
  const buffer = new ArrayBuffer(1024);
  const writable = new InMemoryWritableBuffer(buffer);
  let start = 0;
  const writer = AvroWriter.toBuffer(writable, {
    schema: "string",
    onBlock: ({ offset }) => start = offset,
  });
  await writer.append("abc");
  await writer.close();
  const bytes = new Uint8Array(buffer);
  // The number of records and the size in bytes take one byte each.
  bytes[start + 2] = 100;
  // And after the record there is only the marker with 16 bytes.
  return bytes.slice(0, start + 2 + 4 + 16);
}

// Without these exports, callers can only compare the name of the error.
Deno.test("a caller can catch ReadBufferError by its class", async (t) => {
  await t.step("from a file", async () => {
    const reader = AvroReader.fromBuffer(await makeDamagedFile());
    const error = await assertRejects(
      () => reader.iterRecords()[Symbol.asyncIterator]().next(),
      ReadBufferError,
    );
    assertInstanceOf(error, Error);
  });

  await t.step("from a file, without await", async () => {
    const reader = SyncAvroReader.fromBuffer(await makeDamagedFile());
    assertThrows(
      () => reader.iterRecords()[Symbol.iterator]().next(),
      ReadBufferError,
    );
  });

  await t.step("from a tap", async () => {
    const type = createType("double");
    const buffer = new ArrayBuffer(4);
    const tap = new ReadableTap(new InMemoryReadableBuffer(buffer));
    await assertRejects(() => type.read(tap), ReadBufferError);
    assertThrows(
      () => type.readSync(new SyncReadableTap(buffer)),
      ReadBufferError,
    );
  });
});

Deno.test("a caller can catch WriteBufferError by its class", async () => {
  const data = new Uint8Array(5);
  await assertRejects(
    () => new InMemoryWritableBuffer(new ArrayBuffer(4)).appendBytes(data),
    WriteBufferError,
  );
  assertThrows(
    () => new SyncInMemoryWritableBuffer(new ArrayBuffer(4)).appendBytes(data),
    WriteBufferError,
  );
});

Deno.test("both entry points export the same classes", () => {
  assertStrictEquals(noCodegen.ReadBufferError, ReadBufferError);
  assertStrictEquals(noCodegen.WriteBufferError, WriteBufferError);
});

/** A buffer of a caller's own, which throws the error that is exported. */
class CustomBuffer implements IReadableBuffer {
  #data = new Uint8Array([6, 97, 98, 99]);

  read(offset: number, size: number): Promise<Uint8Array> {
    const { length } = this.#data;
    return offset + size > length
      ? Promise.reject(
        new ReadBufferError("past the end", offset, size, length),
      )
      : Promise.resolve(this.#data.subarray(offset, offset + size));
  }

  canReadMore(offset: number): Promise<boolean> {
    return Promise.resolve(offset < this.#data.length);
  }
}

Deno.test("a tap knows the error from a caller's own buffer", async () => {
  const tap = new ReadableTap(new CustomBuffer());
  assertEquals(await tap.readString(), "abc");
  assertEquals(await tap.isValid(), true);
  await assertRejects(() => tap.readString(), ReadBufferError, "past the end");
  assertEquals(await new ReadableTap(new CustomBuffer(), 5).isValid(), false);
});
