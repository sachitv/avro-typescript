import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { WriteBufferError } from "../../buffers/buffer_sync.ts";
import { SyncBytesChunkSink } from "../bytes_chunk_sink_sync.ts";
import { SyncChunkSinkBuffer } from "../chunk_sink_buffer_sync.ts";

describe("SyncChunkSinkBuffer", () => {
  describe("appendBytes", () => {
    it("writes to the underlying stream", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(10));
      const adapter = new SyncChunkSinkBuffer(writer);

      adapter.appendBytes(new Uint8Array([1, 2, 3]));
      assertEquals(writer.toUint8Array(), new Uint8Array([1, 2, 3]));
    });

    it("ignores writes after close", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(10));
      const adapter = new SyncChunkSinkBuffer(writer);

      adapter.close();
      adapter.appendBytes(new Uint8Array([4, 5]));
      assertEquals(writer.toUint8Array(), new Uint8Array());
    });
  });

  describe("appendBytesFrom", () => {
    it("writes a slice to the underlying stream", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(10));
      const adapter = new SyncChunkSinkBuffer(writer);

      adapter.appendBytesFrom(new Uint8Array([0, 1, 2, 3]), 1, 2);
      assertEquals(writer.toUint8Array(), new Uint8Array([1, 2]));
    });

    it("ignores writes after close", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(10));
      const adapter = new SyncChunkSinkBuffer(writer);

      adapter.close();
      adapter.appendBytesFrom(new Uint8Array([0, 1, 2, 3]), 1, 2);
      assertEquals(writer.toUint8Array(), new Uint8Array());
    });
  });

  describe("isValid and canAppendMore", () => {
    it("reflects closed state", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(10));
      const adapter = new SyncChunkSinkBuffer(writer);

      assertEquals(adapter.isValid(), true);
      assertEquals(adapter.canAppendMore(5), true);

      adapter.close();
      assertEquals(adapter.isValid(), false);
      assertEquals(adapter.canAppendMore(1), false);
    });
  });

  describe("close", () => {
    it("delegates to the underlying writer", () => {
      let closeCount = 0;
      const writer = {
        writeBytes: (_data: Uint8Array) => {},
        writeBytesFrom: (
          _data: Uint8Array,
          _offset: number,
          _length: number,
        ) => {},
        close: () => {
          closeCount++;
        },
      };
      const adapter = new SyncChunkSinkBuffer(writer);
      adapter.close();
      adapter.close(); // idempotent
      assertEquals(closeCount, 1);
    });

    it("does not prevent writer from signalling overflow", () => {
      const writer = new SyncBytesChunkSink(new Uint8Array(2));
      const adapter = new SyncChunkSinkBuffer(writer);

      adapter.appendBytes(new Uint8Array([1, 2]));
      assertThrows(
        () => adapter.appendBytes(new Uint8Array([3])),
        WriteBufferError,
        "Write operation exceeds buffer capacity",
      );
    });
  });
});
