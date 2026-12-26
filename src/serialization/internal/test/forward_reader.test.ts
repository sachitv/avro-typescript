import {
  assert,
  assertEquals,
  assertRejects,
  assertStrictEquals,
  assertThrows,
} from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import vm from "node:vm";
import { ChunkSource } from "../../streams/chunk_source.ts";
import { ForwardReader } from "../forward_reader.ts";
import { fileBytes, ListSource, reusingSource, split } from "./fixtures.ts";

describe("ForwardReader", () => {
  it("starts at offset 0 with nothing unconsumed", () => {
    const reader = new ForwardReader(new ListSource([]));
    assertEquals(reader.offset, 0);
    assertEquals(reader.length, 0);
    assertEquals(reader.peek(0), new Uint8Array(0));
  });

  it("reads chunks only until minLength bytes are unconsumed", async () => {
    const source = new ListSource(split(fileBytes(30), 10, 10));
    const reader = new ForwardReader(source);

    assertEquals(await reader.ensure(15), true);

    // Two of the three 10-byte chunks cover 15 bytes; the third is not read.
    assertEquals(source.calls, 2);
    assertEquals(reader.length, 20);
    await source.close();
  });

  it("does not read when minLength bytes are already unconsumed", async () => {
    const source = new ListSource(split(fileBytes(30), 10, 10));
    const reader = new ForwardReader(source);
    await reader.ensure(15);

    // The first ensure read two whole chunks, so 20 bytes are already here.
    assertEquals(await reader.ensure(20), true);

    assertEquals(source.calls, 2);
  });

  it("returns false at the end of the source, keeping what arrived", async () => {
    const source = new ListSource(split(fileBytes(12), 8));
    const reader = new ForwardReader(source);

    assertEquals(await reader.ensure(20), false);

    assertEquals(reader.length, 12);
    assertEquals(reader.peek(12), fileBytes(12));
  });

  it("does not read again once the source has ended", async () => {
    const source = new ListSource([fileBytes(4)]);
    const reader = new ForwardReader(source);
    // Asks for more than the source has, so the reader sees its end.
    await reader.ensure(10);
    const calls = source.calls;

    // Nothing was consumed, so the 4 bytes are still held: too few for 10,
    // enough for 1. Neither call reads the source again.
    assertEquals(await reader.ensure(10), false);
    assertEquals(await reader.ensure(1), true);

    assertEquals(source.calls, calls);
  });

  it("skips empty chunks", async () => {
    const reader = new ForwardReader(
      new ListSource([new Uint8Array(0), fileBytes(3), new Uint8Array(0)]),
    );

    // Only undefined ends a source; an empty chunk does not.
    assertEquals(await reader.ensure(3), true);
    assertEquals(reader.peek(3), fileBytes(3));
  });

  it("returns a view without copying when the bytes lie in one chunk", async () => {
    const chunk = fileBytes(16);
    const reader = new ForwardReader(new ListSource([chunk]));
    await reader.ensure(16);
    reader.consume(3);

    const view = reader.peek(5);

    // The same memory as the source's chunk, not an equal copy.
    assertStrictEquals(view.buffer, chunk.buffer);
    assertEquals(view.byteOffset, 3);
    assertEquals(view, fileBytes(8).subarray(3));
  });

  it("joins the chunks a range spans, once", async () => {
    const bytes = fileBytes(30);
    const reader = new ForwardReader(new ListSource(split(bytes, 10, 10)));
    await reader.ensure(30);
    reader.consume(4);

    // Bytes 4 to 16 start in the first chunk and end in the second.
    const joined = reader.peek(12);
    const again = reader.peek(12);

    assertEquals(joined, bytes.subarray(4, 16));
    assertEquals(again, bytes.subarray(4, 16));
    assertEquals(again, joined);
    assertStrictEquals(again.buffer, joined.buffer);
    // The rest of the last joined chunk and later chunks are unchanged.
    assertEquals(reader.peek(26), bytes.subarray(4));
  });

  it("consumes across chunk boundaries", async () => {
    const bytes = fileBytes(30);
    const reader = new ForwardReader(new ListSource(split(bytes, 10, 10)));
    await reader.ensure(30);

    reader.consume(10);
    assertEquals([reader.offset, reader.length], [10, 20]);
    // Bytes 10 to 23: all of the second chunk and part of the third.
    reader.consume(13);
    assertEquals([reader.offset, reader.length], [23, 7]);
    assertEquals(reader.peek(7), bytes.subarray(23));
    reader.consume(7);
    assertEquals([reader.offset, reader.length], [30, 0]);
  });

  it("keeps offsets counting after everything is consumed", async () => {
    const bytes = fileBytes(20);
    const reader = new ForwardReader(new ListSource(split(bytes, 5)));
    await reader.ensure(5);
    reader.consume(5);

    // The reader is empty here, but its offset must not restart at 0.
    assertEquals(await reader.ensure(15), true);

    assertEquals(reader.offset, 5);
    assertEquals(reader.peek(15), bytes.subarray(5));
  });

  it("does not overwrite a chunk it has returned a view of", async () => {
    const bytes = fileBytes(30);
    const reader = new ForwardReader(new ListSource(split(bytes, 10, 10)));
    await reader.ensure(10);
    const view = reader.peek(8);

    // This source never reuses a chunk, so only the reader could overwrite
    // the view while it joins the later chunks.
    reader.consume(6);
    await reader.ensure(24);
    reader.peek(24);

    assertEquals(view, bytes.subarray(0, 8));
  });

  it("reassembles a source of 1-byte chunks", async () => {
    const bytes = fileBytes(50);
    const reader = new ForwardReader(
      new ListSource(Array.from(bytes, (b) => Uint8Array.of(b))),
    );

    assertEquals(await reader.ensure(50), true);
    assertEquals(reader.peek(50), bytes);
  });

  it("rejects peek and consume outside the unconsumed bytes", async () => {
    const reader = new ForwardReader(new ListSource([fileBytes(4)]));
    await reader.ensure(4);

    assertThrows(() => reader.peek(5), RangeError, "peek(5)");
    assertThrows(() => reader.peek(-1), RangeError, "peek(-1)");
    assertThrows(() => reader.consume(5), RangeError, "consume(5)");
    assertThrows(() => reader.consume(-1), RangeError, "consume(-1)");
    // The rejected calls did not move the reader.
    assertEquals([reader.offset, reader.length], [0, 4]);
  });

  it("rejects a second ensure while one is still reading", async () => {
    let release!: () => void;
    // Holds the first ensure inside readNext until release is called.
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const source: ChunkSource = new class extends ChunkSource {
      async readNext() {
        await gate;
        return fileBytes(4);
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);

    const first = reader.ensure(4);
    await assertRejects(
      () => reader.ensure(4),
      Error,
      "ensure called while already reading",
    );
    release();

    assert(await first);
    // The reader is usable again once the first ensure finishes.
    assertEquals(await reader.ensure(4), true);
  });

  it("rejects an ensure made from inside the source's readNext", async () => {
    let inner: Promise<unknown> | undefined;
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        inner = assertRejects(
          () => reader.ensure(4),
          Error,
          "ensure called while already reading",
        );
        return Promise.resolve(fileBytes(4));
      }

      close() {
        return Promise.resolve();
      }
    }();
    // readNext uses `reader`, which is declared below it. That works because the
    // constructor does not call readNext; only ensure does, once `reader` is set.
    const reader = new ForwardReader(source);

    assert(await reader.ensure(4));
    // The inner call was rejected without disturbing the outer one.
    assert((await inner) instanceof Error);
  });

  it("allows ensure again after a read fails", async () => {
    let fail = true;
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        if (fail) {
          fail = false;
          return Promise.reject(new TypeError("network"));
        }
        return Promise.resolve(fileBytes(2));
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);

    await assertRejects(() => reader.ensure(2), TypeError, "network");

    assertEquals(await reader.ensure(2), true);
  });

  it("rejects byte counts that are not non-negative integers", async () => {
    const reader = new ForwardReader(new ListSource([fileBytes(4)]));
    await reader.ensure(4);

    for (const count of [NaN, 1.5, Infinity]) {
      assertThrows(
        () => reader.peek(count),
        RangeError,
        "expected a non-negative integer byte count",
      );
      assertThrows(
        () => reader.consume(count),
        RangeError,
        "expected a non-negative integer byte count",
      );
    }
    for (const count of [NaN, 1.5, -1, Infinity]) {
      await assertRejects(
        () => reader.ensure(count),
        RangeError,
        "expected a non-negative integer byte count",
      );
    }
    // Nothing was read or consumed.
    assertEquals([reader.offset, reader.length], [0, 4]);
    assertEquals(reader.peek(4), fileBytes(4));
  });

  it("treats consume(0) as a no-op", async () => {
    const reader = new ForwardReader(new ListSource(split(fileBytes(8), 3)));
    // Leaves the first chunk in the reader's buffer and the second in place.
    await reader.ensure(8);

    reader.consume(0);

    assertEquals([reader.offset, reader.length], [0, 8]);
    assertEquals(reader.peek(8), fileBytes(8));
  });

  it("keeps the chunks that arrived before a read fails", async () => {
    let reads = 0;
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        reads++;
        if (reads === 1) {
          return Promise.resolve(fileBytes(3));
        }
        return Promise.reject(new TypeError("network"));
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);

    // The first read delivers 3 bytes, then the second fails.
    await assertRejects(() => reader.ensure(10), TypeError, "network");

    assertEquals([reader.offset, reader.length], [0, 3]);
    assertEquals(reader.peek(3), fileBytes(3));
  });

  it("keeps separate readers independent", async () => {
    const a = new ForwardReader(new ListSource(split(fileBytes(6), 2)));
    const b = new ForwardReader(new ListSource([fileBytes(20).subarray(10)]));
    await a.ensure(6);
    await b.ensure(10);

    a.consume(4);

    assertEquals([b.offset, b.length], [0, 10]);
    assertEquals(b.peek(3), fileBytes(20).subarray(10, 13));
    assertEquals(a.peek(2), fileBytes(6).subarray(4));
  });

  it("copies only the bytes a range needs from the last chunk", async () => {
    const bytes = fileBytes(1000);
    const chunks = split(bytes, 5);
    const reader = new ForwardReader(new ListSource(chunks));
    // The chunks hold 5 and 995 bytes, so this needs 3 from the second.
    await reader.ensure(8);

    const joined = reader.peek(8);
    assertEquals(joined, bytes.subarray(0, 8));
    // The buffer holds the 8 bytes asked for, not all 1000.
    assertEquals(joined.buffer.byteLength, 8);
    reader.consume(8);

    // The rest of the last chunk is still a view of it.
    assertStrictEquals(reader.peek(992).buffer, chunks[1]!.buffer);
    assertEquals(reader.peek(992), bytes.subarray(8));
  });

  it("reads correctly from a source that reuses one buffer", async () => {
    const bytes = fileBytes(5000);
    // Ranges spanning several chunks, several ranges in one chunk, and ranges
    // just short of a chunk, so that the boundary drifts through them.
    for (const [chunkSize, take] of [[1, 7], [16, 50], [64, 9], [300, 299]]) {
      const source = reusingSource(bytes, chunkSize!);
      const reader = new ForwardReader(source);
      while (await reader.ensure(take!)) {
        const { offset } = reader;
        // A short peek first, as the parsers do for a block's head.
        assertEquals(reader.peek(3), bytes.subarray(offset, offset + 3));
        assertEquals(
          reader.peek(take!),
          bytes.subarray(offset, offset + take!),
        );
        reader.consume(take!);
      }
      // What is left when the source ends is shorter than `take`.
      assertEquals(
        reader.peek(reader.length),
        bytes.subarray(reader.offset),
      );
      await source.close();
    }
  });

  it("grows its buffer geometrically when a range is extended", async () => {
    const reader = new ForwardReader(
      new ListSource(Array.from({ length: 4096 }, () => Uint8Array.of(1))),
    );
    const buffers = new Set<ArrayBufferLike>();
    // Each step asks for one more byte, so a buffer sized to fit would be
    // replaced on every one of the 4096 steps.
    while (await reader.ensure(reader.length + 1)) {
      buffers.add(reader.peek(reader.length).buffer);
    }
    assertEquals(reader.length, 4096);
    // Doubling from 1 to 4096 takes about 12 buffers.
    assert(buffers.size < 20, `${buffers.size} buffers`);
  });

  it("caps the buffer reserved for a large ensure", async () => {
    const bytes = fileBytes(30);
    const reader = new ForwardReader(new ListSource(split(bytes, 10, 10)));

    // Like a truncated file whose block claims 2 GiB.
    assertEquals(await reader.ensure(2 ** 31), false);

    assertEquals(reader.length, 30);
    const all = reader.peek(reader.length);
    assertEquals(all, bytes);
    // MAX_RESERVED_BYTES, which the module does not export.
    assert(all.buffer.byteLength <= 1024 * 1024);
  });

  it("reads a range over the reservation cap into an exact buffer", async () => {
    const chunk = new Uint8Array(100_000);
    const chunkCount = 53;
    // About 5.3 MB, over the 1 MiB cap, ending inside the last chunk.
    const total = chunkCount * chunk.length - 7;
    let served = 0;
    const reader = new ForwardReader(
      new class extends ChunkSource {
        readNext() {
          assert(served < chunkCount, "read past the range");
          // One reused buffer, filled with the chunk's number (1, 2, ...).
          chunk.fill(++served);
          return Promise.resolve(chunk);
        }

        close() {
          return Promise.resolve();
        }
      }(),
    );

    assertEquals(await reader.ensure(total), true);

    assertEquals(served, chunkCount);
    const all = reader.peek(total);
    // Doubling alone would overshoot; the last step is sized exactly.
    assertEquals(all.buffer.byteLength, total);
    // Each byte must hold the number of the chunk it came from. Counting the
    // mismatches avoids a 5 MB diff when this fails.
    let wrong = 0;
    for (let i = 0; i < total; i++) {
      if (all[i] !== Math.floor(i / chunk.length) + 1) {
        wrong++;
      }
    }
    assertEquals(wrong, 0);
  });

  it("grows geometrically over the reservation cap", async () => {
    const buffers = new Set<ArrayBufferLike>();
    const reader: ForwardReader = new ForwardReader(
      new class extends ChunkSource {
        readNext() {
          assert(reader.length < 5_300_000, "read past the range");
          // All held bytes are in the reader's buffer by now, so this records
          // each buffer it grows through.
          buffers.add(reader.peek(reader.length).buffer);
          return Promise.resolve(new Uint8Array(100_000));
        }

        close() {
          return Promise.resolve();
        }
      }(),
    );
    assertEquals(await reader.ensure(5_300_000), true);
    // Growing to fit each of the 53 chunks would use about 53 buffers.
    assert(buffers.size < 8, `${buffers.size} buffers`);
  });

  it("does not copy a large range for each byte it moves forward", async () => {
    const size = 1.5 * 1024 * 1024;
    // One large chunk, then single bytes, so every step needs another read.
    const reader = new ForwardReader(
      new ListSource([
        new Uint8Array(size - 1),
        ...Array.from({ length: 50 }, () => Uint8Array.of(1)),
      ]),
    );
    let copies = 0;
    let previous: ArrayBufferLike | undefined;
    while (await reader.ensure(size)) {
      // Copied to another buffer, or to the start of the same one.
      const { buffer, byteOffset } = reader.peek(size);
      if (buffer !== previous || byteOffset === 0) {
        copies++;
      }
      previous = buffer;
      reader.consume(1);
    }
    assertEquals(reader.offset, 50);
    // Copying on every step would make 50 or more.
    assert(copies <= 3, `${copies} copies`);
  });

  it("keeps bytes correct when a reused buffer is overwritten between ensures", async () => {
    const bytes = fileBytes(12);
    const reader = new ForwardReader(reusingSource(bytes, 4));

    // The second 4-byte chunk is still in the source's buffer after this.
    assertEquals(await reader.ensure(6), true);
    reader.consume(2);
    // The third chunk overwrites it, so its bytes must be copied first.
    assertEquals(await reader.ensure(9), true);

    assertEquals(reader.peek(reader.length), bytes.subarray(2));
  });

  it("accepts Uint8Array chunks from another realm", async () => {
    const chunk = vm.runInNewContext("new Uint8Array([1, 2, 3])") as Uint8Array;
    // Another realm has its own Uint8Array, so instanceof cannot be used.
    assert(!(chunk instanceof Uint8Array));
    const reader = new ForwardReader(new ListSource([chunk]));

    assertEquals(await reader.ensure(3), true);

    assertEquals(Array.from(reader.peek(3)), [1, 2, 3]);
  });

  it("rejects chunks that are not Uint8Arrays", async () => {
    const chunk = new ArrayBuffer(4) as unknown as Uint8Array;
    const reader = new ForwardReader(new ListSource([chunk]));
    await assertRejects(
      () => reader.ensure(1),
      TypeError,
      "Expected Uint8Array chunks, got [object ArrayBuffer]",
    );
  });

  it("never writes over a joined view it has returned", async () => {
    const bytes = fileBytes(40);
    const reader = new ForwardReader(new ListSource(split(bytes, 5, 5, 10, 5)));
    // Asks for 10 bytes so that the reader's buffer has 2 to spare after the 8.
    await reader.ensure(10);
    // Spans two chunks, so this is a view of that buffer.
    const first = reader.peek(8);

    // After a partial consume, this first appends in the spare room, then grows.
    reader.consume(3);
    await reader.ensure(12);
    const second = reader.peek(12);
    // Consuming everything held, then joining again, must not reuse it.
    reader.consume(reader.length);
    await reader.ensure(12);
    reader.peek(12);

    assertEquals(first, bytes.subarray(0, 8));
    assertEquals(second, bytes.subarray(3, 15));
  });

  it("counts bytes consumed while ensure is still reading", async () => {
    let release!: () => void;
    // Holds the second read until the test has consumed.
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const bytes = fileBytes(30);
    const chunks = split(bytes, 10, 10);
    const source: ChunkSource = new class extends ChunkSource {
      async readNext() {
        if (chunks.length === 2) {
          await gate;
        }
        return chunks.shift();
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);
    await reader.ensure(10);

    const pending = reader.ensure(15);
    const view = reader.peek(7);
    reader.consume(7);
    release();

    // The second chunk leaves only 13 bytes, so ensure must read the third.
    assertEquals(await pending, true);
    assertEquals([reader.offset, reader.length], [7, 23]);
    assertEquals(reader.peek(23), bytes.subarray(7));
    assertEquals(view, bytes.subarray(0, 7));
  });

  it("reads on after rejecting a chunk partway through a range", async () => {
    const bytes = fileBytes(8);
    const bad = "oops" as unknown as Uint8Array;
    const reader = new ForwardReader(
      new ListSource([bytes.slice(0, 3), bad, bytes.slice(3)]),
    );

    await assertRejects(() => reader.ensure(8), TypeError);

    // The bad chunk is dropped and the bytes before it are kept.
    assertEquals([reader.offset, reader.length], [0, 3]);
    assertEquals(await reader.ensure(8), true);
    assertEquals(reader.peek(8), bytes);
  });

  it("stays bounded after a large request fails and a smaller one follows", async () => {
    const mib = 1024 * 1024;
    const chunkSize = 64 * 1024;
    let reads = 0;
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        reads++;
        // 3 MiB is 48 chunks, plus the read that failed.
        assert(reads < 50, "read past the range");
        if (reads === 20) {
          return Promise.reject(new TypeError("network"));
        }
        return Promise.resolve(new Uint8Array(chunkSize).fill(reads));
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);
    await assertRejects(() => reader.ensure(10 * mib), TypeError, "network");

    assertEquals(await reader.ensure(3 * mib), true);

    const view = reader.peek(3 * mib);
    // At most double what was asked, not the abandoned 10 MiB.
    assert(view.buffer.byteLength <= 6 * mib);
    // Read 20 failed, so the bytes of read 19 are followed by those of 21.
    assertEquals(view[19 * chunkSize - 1], 19);
    assertEquals(view[19 * chunkSize], 21);
  });

  it("sizes its buffer exactly around the reservation cap", async () => {
    const cap = 1024 * 1024;
    // fileBytes repeats every 256 bytes, so an odd chunk size keeps the last
    // chunk from starting like the one before it.
    for (const size of [cap - 1, cap, cap + 1]) {
      const bytes = fileBytes(size);
      const reader = new ForwardReader(
        new ListSource(split(bytes, 1000, cap / 2 + 1)),
      );

      assertEquals(await reader.ensure(size), true);

      const view = reader.peek(size);
      assertEquals(view.buffer.byteLength, size);
      // Compared this way to avoid a 1 MB diff when it fails.
      assert(view.every((byte, i) => byte === bytes[i]));
    }
  });

  it("refuses a source that is locked by another reader", async () => {
    const source = new ListSource([fileBytes(4)]);
    const reader = new ForwardReader(source);

    assertThrows(
      () => new ForwardReader(source),
      Error,
      "This source is locked by another reader",
    );

    // The first reader still works.
    assertEquals(await reader.ensure(4), true);
    assertEquals(reader.peek(4), fileBytes(4));
  });

  it("frees its source for another reader when released", async () => {
    const source = new ListSource(split(fileBytes(12), 4, 4));
    const first = new ForwardReader(source);
    await first.ensure(6);
    first.consume(1);

    first.releaseLock();
    first.releaseLock();

    // The first reader is finished, and dropped the 7 bytes it still held.
    assertEquals([first.offset, first.length], [1, 0]);
    await assertRejects(() => first.ensure(0), Error, "This reader was closed");
    // The next reader starts at the source's next chunk.
    const second = new ForwardReader(source);
    assertEquals(await second.ensure(4), true);
    assertEquals(second.peek(4), fileBytes(12).subarray(8));
    // Releasing the first again must not unlock the second.
    first.releaseLock();
    assertThrows(() => new ForwardReader(source), Error, "locked");
  });

  it("stays locked until a read in progress has finished", async () => {
    let release!: () => void;
    // Holds the read until the test has released the lock.
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const source: ChunkSource = new class extends ChunkSource {
      async readNext() {
        await gate;
        return fileBytes(4);
      }

      close() {
        return Promise.resolve();
      }
    }();
    const first = new ForwardReader(source);
    const pending = first.ensure(4);

    first.releaseLock();

    assertThrows(() => new ForwardReader(source), Error, "locked");
    release();
    await assertRejects(() => pending, Error, "This reader was closed");
    assertEquals(first.length, 0);
    new ForwardReader(source);
  });

  it("refuses to show bytes once released", () => {
    const reader = new ForwardReader(new ListSource([]));
    reader.releaseLock();
    assertThrows(() => reader.peek(0), Error, "This reader was closed");
  });

  it("reports being closed even if the source's own unlock fails", async () => {
    const source = new class extends ListSource {
      override lock(): () => void {
        return () => {
          throw new Error("unlock failure");
        };
      }
    }([fileBytes(4)]);
    const reader = new ForwardReader(source);
    const pending = reader.ensure(4);

    // Unlocks once the read in progress has finished.
    reader.releaseLock();

    await assertRejects(() => pending, Error, "This reader was closed");
  });

  it("reports being closed when that made the read fail", async () => {
    const source: ChunkSource = new class extends ChunkSource {
      readNext() {
        reader.releaseLock();
        return Promise.reject(new Error("aborted"));
      }

      close() {
        return Promise.resolve();
      }
    }();
    const reader = new ForwardReader(source);

    await assertRejects(
      () => reader.ensure(1),
      Error,
      "This reader was closed",
    );
    new ForwardReader(source);
  });
});
