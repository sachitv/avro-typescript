/*
 * Reads damaged data in every way, for serialization_fuzz.ts. Each line of the
 * input is a seed and the number of an input. Each line of the output has the
 * data, and what each way gave, in groups that must agree.
 */
import { createHash } from "node:crypto";
import process from "node:process";
import { createInterface } from "node:readline";
import { inflateRawSync } from "node:zlib";
import { EXTRA_BYTES } from "./checks.ts";
import { toLibrary } from "./convert.ts";
import { makeCase, type Plain, Random, toHex } from "./generate.ts";
import {
  CODECS,
  DEFAULT,
  lib,
  readers,
  readFile,
  readSyncTap,
  readTap,
  writeFile,
} from "./library.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/** Default values can make a small record very large in another version. */
const LARGE_RESULT = 100_000;

/** The damaged data as hex, and what each way to read it gave. */
export interface Answer {
  data: string;
  groups: Record<string, Record<string, string>>;
}

/** Lengths and counts that are negative, very large, or too long. */
const PARTS = [
  [1],
  [2],
  [0x80],
  [0xff, 0xff, 0xff, 0xff, 0x0f],
  [0xfe, 0xff, 0xff, 0xff, 0x0f],
  [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
  [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
];

function concat(...parts: ArrayLike<number>[]): Uint8Array {
  const length = parts.reduce((sum, part) => sum + part.length, 0);
  const result = new Uint8Array(length);
  let position = 0;
  for (const part of parts) {
    result.set(part, position);
    position += part.length;
  }
  return result;
}

/** Returns a changed copy. */
function damage(random: Random, data: Uint8Array): Uint8Array {
  const copy = data.slice();
  const position = random.int(data.length);
  switch (data.length > 0 ? random.int(5) : 4) {
    case 0:
      return copy.slice(0, position);
    case 1:
      for (let left = 1 + random.int(3); left > 0; left--) {
        copy[random.int(copy.length)] ^= 1 << random.int(8);
      }
      return copy;
    case 2:
      return concat(
        copy.subarray(0, position),
        random.pick(PARTS),
        copy.subarray(position + random.int(2)),
      );
    case 3:
      copy[position] = random.int(256);
      return copy;
    default:
      return concat(copy, [random.int(256)]);
  }
}

/** Returns a value as text, with what JSON leaves out. */
function toText(value: unknown): string {
  const text = JSON.stringify(value, function (this: Any, key, item) {
    // JSON has the text of a date here already, and null for an invalid one.
    if (this[key] instanceof Date) {
      return `date ${this[key].getTime()}`;
    }
    if (typeof item === "bigint") {
      return `${item}n`;
    }
    if (item instanceof Uint8Array) {
      return `bytes ${toHex(item)}`;
    }
    if (item instanceof Map) {
      return ["map", ...item];
    }
    if (Object.is(item, -0)) {
      return "number -0";
    }
    return typeof item === "number" && !Number.isFinite(item)
      ? `number ${item}`
      : item;
  });
  return text ?? "undefined";
}

/** Returns the result as text, or only that it failed. */
async function read(run: () => unknown): Promise<string> {
  let value: unknown;
  try {
    value = await run();
  } catch (error) {
    return error instanceof Error && !/call stack/.test(error.message)
      ? "an error"
      : `a bad error: ${error}`;
  }
  const text = toText(value);
  return text.length < 500
    ? text
    : `${text.slice(0, 100)}... ${
      createHash("md5").update(text).digest("hex")
    }`;
}

/** Whether a deflate file has a block that goes on after its compressed data. */
function hasExtraBytes(file: Uint8Array): boolean {
  let hasExtra = false;
  // The sync reader takes a decoder of ours, which sees each block. So this
  // does not have to find the blocks itself.
  const reader = lib.SyncAvroReader.fromBuffer(file, {
    decoders: {
      deflate: {
        decode: (data: Uint8Array) => {
          // The types do not have the result with `info`.
          const { buffer, engine } = inflateRawSync(
            data,
            { info: true },
          ) as Any;
          // What the decompression has read, despite its name.
          hasExtra ||= engine.bytesWritten < data.length;
          return new Uint8Array(buffer);
        },
      },
    },
  });
  Array.from(reader.iterRecords());
  return hasExtra;
}

/** The ways to read a value, in groups that must agree. */
function getWays(
  type: Any,
  data: Uint8Array,
): Record<string, Record<string, () => unknown>> {
  const { readSync: _, read: _read, ...whole } = readers(type, data);
  const withPosition = (tap: Any, run: (tap: Any) => unknown) => async () => [
    await run(tap),
    tap.getPos(),
  ];
  return {
    // These refuse data after the value.
    "all data": whole,
    "one value": {
      readSync: withPosition(readSyncTap(data), (tap) => type.readSync(tap)),
      read: withPosition(readTap(data), (tap) => type.read(tap)),
    },
    // A resolver does not have these.
    ...type.skip && {
      "skip": {
        skipSync: withPosition(readSyncTap(data), (tap) => type.skipSync(tap)),
        skip: withPosition(readTap(data), (tap) => type.skip(tap)),
      },
    },
  };
}

function prepare(seed: number) {
  const { schema, names, values, reader } = makeCase(seed);
  const type = lib.createType(schema, DEFAULT) as Any;
  const readerType = lib.createType(reader, DEFAULT) as Any;
  let resolver: Any;
  try {
    resolver = readerType.createResolver(type);
  } catch {
    // About one of 5,000 versions can read no value at all, such as ["null"]
    // for [long]. The comparison with Java checks that this is right.
  }
  const library = values.map((value: Plain) =>
    toLibrary(schema, value, type, names, DEFAULT)
  );
  const encoded = library.map((value) =>
    new Uint8Array(type.toSyncBuffer(value))
  );
  const isLarge = resolver && encoded.some((data) => {
    try {
      return toText(resolver.fromBytes(data)).length > LARGE_RESULT;
    } catch {
      return false; // The other version cannot read it.
    }
  });
  const types: Record<string, Any> = isLarge || !resolver
    ? { read: type }
    : { read: type, resolve: resolver };
  return {
    seed,
    types,
    encoded,
    files: CODECS.map((codec) => writeFile(schema, library, codec, true)),
  };
}

let current: ReturnType<typeof prepare> | undefined;
for await (const line of createInterface({ input: process.stdin })) {
  const { seed, index, kind } = JSON.parse(line);
  if (current?.seed !== seed) {
    current = prepare(seed);
  }
  const { types, encoded, files } = current!;
  const random = new Random(seed * 1000 + index);
  const groups: Record<string, Record<string, () => unknown>> = {};
  let data: Uint8Array;
  if (kind === "file") {
    const codec = index % CODECS.length;
    const file = data = damage(random, await files[codec]);
    groups[`a ${CODECS[codec]} file`] = {
      sync: () => readFile(file, true),
      async: () => readFile(file, false),
    };
  } else {
    data = damage(random, encoded[index % encoded.length]);
    for (const [what, type] of Object.entries(types)) {
      for (const [group, ways] of Object.entries(getWays(type, data))) {
        groups[`${what}, ${group}`] = ways;
      }
    }
  }
  const answer: Answer = { data: toHex(data), groups: {} };
  for (const [group, ways] of Object.entries(groups)) {
    answer.groups[group] = {};
    for (const [name, run] of Object.entries(ways)) {
      answer.groups[group][name] = await read(run);
    }
  }
  const file = answer.groups["a deflate file"];
  if (
    file?.async === "an error" && file.sync.startsWith("[") &&
    hasExtraBytes(data)
  ) {
    file.async = EXTRA_BYTES;
  }
  process.stdout.write(`${JSON.stringify(answer)}\n`);
}
