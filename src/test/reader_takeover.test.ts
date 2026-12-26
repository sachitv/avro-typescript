/**
 * Closes a reader at every point of reading a file, while a second reader takes
 * over its input. Neither may ever see a wrong record.
 */
import { assert, assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { AvroReader } from "../avro_reader.ts";
import { AvroWriter } from "../avro_writer.ts";
import { AvroFileParser } from "../serialization/avro_file_parser.ts";
import { InMemoryWritableBuffer } from "../serialization/buffers/in_memory_buffer.ts";
import type { Decoder } from "../serialization/decoders/decoder.ts";
import { ChunkSource } from "../serialization/streams/chunk_source.ts";

const ROWS = ["a", "bb", "ccc", "dddd", "eeeee", "ffffff"];
/** Small enough that the file below has several blocks. */
const BLOCK_SIZE = 8;
/** Small enough that blocks are split between chunks. */
const CHUNK_SIZE = 40;
/** More microtasks than reading every record takes. */
const MAX_STEPS = 2000;
/**
 * Decompressing does not finish while microtasks run, so for deflate more steps
 * would all close the reader at the same point: during the first block.
 */
const DEFLATE_STEPS = 60;

/** The "flip" codec inverts every byte, so unread or overwritten data shows. */
const flip = (data: Uint8Array) => data.map((byte) => ~byte);

async function writeFile(codec: string): Promise<Uint8Array> {
  const buffer = new InMemoryWritableBuffer(new ArrayBuffer(4096));
  const writer = AvroWriter.toBuffer(buffer, {
    schema: "string",
    codec,
    blockSize: BLOCK_SIZE,
    encoders: { flip: { encode: (data) => Promise.resolve(flip(data)) } },
  });
  for (const row of ROWS) {
    await writer.append(row);
  }
  await writer.close();
  return new Uint8Array(buffer.getBufferCopy());
}

/** Lets `count` microtasks run. */
async function microtasks(count: number): Promise<void> {
  for (let i = 0; i < count; i++) {
    await null;
  }
}

/** Decodes "flip" slowly, and notes whether its input changed meanwhile. */
class SlowFlipDecoder implements Decoder {
  inputChanged = false;

  async decode(data: Uint8Array): Promise<Uint8Array> {
    const before = flip(data);
    await microtasks(5);
    const after = flip(data);
    this.inputChanged ||= before.some((byte, i) => byte !== after[i]);
    return after;
  }
}

/**
 * Serves a file in chunks through one buffer, so that each chunk overwrites the
 * one before it, even one that another reader was given.
 */
class ReusedBuffer {
  #file: Uint8Array;
  #buffer = new Uint8Array(CHUNK_SIZE);
  #at = 0;

  constructor(file: Uint8Array) {
    this.#file = file;
  }

  next(): Uint8Array | undefined {
    const chunk = this.#file.subarray(this.#at, this.#at + CHUNK_SIZE);
    this.#at += chunk.length;
    this.#buffer.set(chunk);
    return chunk.length === 0
      ? undefined
      : this.#buffer.subarray(0, chunk.length);
  }

  rewind(): void {
    this.#at = 0;
  }
}

interface OpenReader {
  records: AsyncIterableIterator<unknown>;
  close(): unknown;
}

/** Makes an input over `data`, and returns a function that opens a reader. */
type Input = (data: ReusedBuffer) => (flip: Decoder) => OpenReader;

const inputs: Record<string, Input> = {
  "a web stream": (data) => {
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        // Never closed, as the next reader could not read a closed stream.
        controller.enqueue(data.next());
      },
      // Without a queue, no chunk is read before a reader asks for it.
    }, { highWaterMark: 0 });
    return (flip) => {
      const reader = AvroReader.fromStream(stream, { decoders: { flip } });
      return { records: reader.iterRecords(), close: () => reader.close() };
    };
  },
  "a custom source": (data) => {
    const source = new class extends ChunkSource {
      async readNext() {
        await microtasks(3);
        return data.next();
      }

      close() {
        return Promise.resolve();
      }
    }();
    return (flip) => {
      const parser = new AvroFileParser(source, { decoders: { flip } });
      return {
        records: parser.iterRecords(),
        close: () => parser.releaseLock(),
      };
    };
  },
};

/** Reads until the last record, or until the reader fails. */
async function readAll(reader: OpenReader) {
  const rows: unknown[] = [];
  let error: string | undefined;
  try {
    for await (const row of reader.records) {
      rows.push(row);
      if (rows.length === ROWS.length) {
        break;
      }
    }
  } catch (e) {
    error = (e as Error).message;
  }
  return { rows, error };
}

describe("closing a reader while another takes over its input", () => {
  for (const [name, input] of Object.entries(inputs)) {
    for (const codec of ["null", "flip", "deflate"]) {
      it(`never mixes up records of ${name} with codec ${codec}`, async () => {
        const file = await writeFile(codec);
        const maxSteps = codec === "deflate" ? DEFLATE_STEPS : MAX_STEPS;
        let finished = false;
        // Closes after 0, 1, 2, ... microtasks, until all records are read first.
        for (let steps = 0; steps < maxSteps && !finished; steps++) {
          const message = `closed after ${steps} microtasks`;
          const data = new ReusedBuffer(file);
          const open = input(data);
          const decoder = new SlowFlipDecoder();
          const first = open(decoder);
          const reading = readAll(first);

          await microtasks(steps);
          const closing = first.close();
          let second: OpenReader;
          try {
            second = open(new SlowFlipDecoder());
          } catch {
            // Still locked by a read in progress, so wait for that to finish.
            await reading;
            second = open(new SlowFlipDecoder());
          }
          data.rewind();
          const taken = await readAll(second);
          const { rows, error } = await reading;
          await closing;

          finished = error === undefined;
          assertEquals(
            error,
            finished
              ? undefined
              : "This reader was closed and cannot read any more",
            message,
          );
          assertEquals(
            rows,
            finished ? ROWS : ROWS.slice(0, rows.length),
            message,
          );
          assertEquals(taken, { rows: ROWS, error: undefined }, message);
          assert(!decoder.inputChanged, message);
        }
        // Otherwise some points were never tried.
        assertEquals(finished, codec !== "deflate");
      });
    }
  }
});
