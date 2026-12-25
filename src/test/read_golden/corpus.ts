import { SyncAvroFileWriter } from "../../serialization/avro_file_writer_sync.ts";
import {
  SyncInMemoryWritableBuffer,
} from "../../serialization/buffers/in_memory_buffer_sync.ts";
import { parseBlockHead } from "../../serialization/container/parse_block_head.ts";
import { parseHeader } from "../../serialization/container/parse_header.ts";
import { isNeedMore } from "../../serialization/container/need_more.ts";
import {
  avroString,
  headerBytes,
  varint,
} from "../../serialization/container/test/container_fixtures.ts";
import type { DecoderRegistry } from "../../serialization/decoders/decoder.ts";
import type { SyncDecoderRegistry } from "../../serialization/decoders/decoder_sync.ts";
import type { SyncEncoderRegistry } from "../../serialization/encoders/encoder_sync.ts";
import type { SchemaLike } from "../../type/create_type.ts";

/** A container file to read, and how to read it. */
export interface GoldenCase {
  name: string;
  bytes: Uint8Array;
  readerSchema?: unknown;
  /** Custom async codec decoders, for a file with a custom codec. */
  decoders?: DecoderRegistry;
  /** Custom sync codec decoders, for a file with a custom codec. */
  syncDecoders?: SyncDecoderRegistry;
}

// Covers every schema type the container header has to carry, including an
// enum, a named type reused by reference (`previous: "Hash"`), a long field
// whose default exceeds int32 but is within 2^53, a map-of-int field with a
// non-empty default, and a timestamp-millis field (decoded as a Date).
const ROW_SCHEMA = {
  type: "record",
  name: "Row",
  fields: [
    { name: "id", type: "long" },
    { name: "label", type: "string" },
    { name: "payload", type: "bytes" },
    { name: "tags", type: { type: "array", items: "string" } },
    { name: "attrs", type: { type: "map", values: "int" } },
    { name: "score", type: ["null", "double"] },
    { name: "kind", type: { type: "enum", name: "Kind", symbols: ["A", "B"] } },
    { name: "hash", type: { type: "fixed", name: "Hash", size: 4 } },
    { name: "previous", type: ["null", "Hash"] },
    { name: "bigValue", type: "long", default: 3_000_000_000 },
    {
      name: "limits",
      type: { type: "map", values: "int" },
      default: { max: 1 },
    },
    {
      name: "createdAt",
      type: { type: "long", logicalType: "timestamp-millis" },
    },
  ],
} as const;

/** A reader schema for `ROW_SCHEMA` files that drops and reorders fields. */
const ROW_READER_SCHEMA = {
  type: "record",
  name: "Row",
  fields: [
    { name: "label", type: "string" },
    { name: "id", type: "long" },
    { name: "extra", type: "int", default: 7 },
  ],
};

// Covers every primitive field type. The reader schema keeps only the int
// and float fields (promoted) and drops a field of every other type, plus
// second int and float fields, so each primitive type is also skipped.
const PRIMITIVE_SCHEMA = {
  type: "record",
  name: "AllPrimitives",
  fields: [
    { name: "nothing", type: "null" },
    { name: "flag", type: "boolean" },
    { name: "count", type: "int" },
    { name: "countDropped", type: "int" },
    { name: "big", type: "long" },
    { name: "ratio", type: "float" },
    { name: "ratioDropped", type: "float" },
    { name: "measure", type: "double" },
    { name: "blob", type: "bytes" },
    { name: "text", type: "string" },
    {
      name: "color",
      type: {
        type: "enum",
        name: "Color",
        symbols: ["RED", "GREEN", "BLUE"],
      },
    },
    {
      name: "digest",
      type: { type: "fixed", name: "Digest", size: 4 },
    },
  ],
} as const;

/** Promotes int to long and float to double, and drops the other fields. */
const PRIMITIVE_READER_SCHEMA = {
  type: "record",
  name: "AllPrimitives",
  fields: [
    { name: "count", type: "long" },
    { name: "ratio", type: "double" },
  ],
};

/** Arrays of each primitive type, plus maps of long and of string. */
const ARRAY_SCHEMA = {
  type: "record",
  name: "PrimitiveArrays",
  fields: [
    { name: "ints", type: { type: "array", items: "int" } },
    { name: "longs", type: { type: "array", items: "long" } },
    { name: "floats", type: { type: "array", items: "float" } },
    { name: "doubles", type: { type: "array", items: "double" } },
    { name: "flags", type: { type: "array", items: "boolean" } },
    { name: "texts", type: { type: "array", items: "string" } },
    { name: "blobs", type: { type: "array", items: "bytes" } },
    { name: "byLong", type: { type: "map", values: "long" } },
    { name: "byText", type: { type: "map", values: "string" } },
  ],
} as const;

/** A record whose array and map are hand-encoded in several blocks. */
const NEGATIVE_BLOCK_SCHEMA = {
  type: "record",
  name: "NegativeBlocks",
  fields: [
    { name: "id", type: "long" },
    { name: "nums", type: { type: "array", items: "long" } },
    { name: "lookup", type: { type: "map", values: "string" } },
  ],
} as const;

/** Keeps only `id`, so the array and the map are skipped. */
const NEGATIVE_BLOCK_READER_SCHEMA = {
  type: "record",
  name: "NegativeBlocks",
  fields: [{ name: "id", type: "long" }],
};

/** A small record written through the custom XOR codec. */
const CUSTOM_CODEC_SCHEMA = {
  type: "record",
  name: "CustomCodec",
  fields: [
    { name: "id", type: "long" },
    { name: "flag", type: "boolean" },
    { name: "ratio", type: "float" },
    { name: "label", type: "string" },
  ],
} as const;

// The custom codec transforms every byte with XOR; its name is fixed.
const XOR_CODEC = "xor";
const XOR_KEY = 0xa5;

/** XORs every byte with the fixed key. */
function xorBytes(data: Uint8Array): Uint8Array {
  return Uint8Array.from(data, (byte) => byte ^ XOR_KEY);
}

/** Async XOR decoder for the custom-codec case. */
const CUSTOM_DECODERS: DecoderRegistry = {
  [XOR_CODEC]: {
    decode: (data) => Promise.resolve(xorBytes(data)),
  },
};

/** Sync XOR decoder for the custom-codec case. */
const CUSTOM_SYNC_DECODERS: SyncDecoderRegistry = {
  [XOR_CODEC]: {
    decode: (data) => xorBytes(data),
  },
};

/** Sync XOR encoder used to write the custom-codec case. */
const CUSTOM_SYNC_ENCODERS: SyncEncoderRegistry = {
  [XOR_CODEC]: {
    encode: (data) => xorBytes(data),
  },
};

const INT_VALUES = [
  -2147483648,
  2147483647,
  0,
  -1,
  1,
  123456789,
  -123456789,
] as const;

// Longs at and around 2^48 and 2^53, plus the int64 extremes.
const LONG_VALUES = [
  -9223372036854775808n,
  9223372036854775807n,
  281474976710655n,
  281474976710656n,
  281474976710657n,
  -281474976710656n,
  9007199254740991n,
  9007199254740992n,
  9007199254740993n,
  -9007199254740993n,
  0n,
  -1n,
  1n,
] as const;

const FLOAT_VALUES = [
  0,
  -0,
  1.5,
  -2.75,
  NaN,
  Infinity,
  -Infinity,
  3.4e38,
  1e-30,
  123456.75,
] as const;

const DOUBLE_VALUES = [
  0,
  -0,
  1.5,
  -2.75,
  NaN,
  Infinity,
  -Infinity,
  3.141592653589793,
  1.7976931348623157e308,
  5e-324,
] as const;

// Short non-ASCII strings stay within the short-string decode path, and the
// long ones pass 200 characters.
const TEXT_VALUES = [
  "",
  "plain ascii",
  "café",
  "naïve résumé",
  "日本語テスト",
  "😀🚀 emoji",
  "日本語 café 😀",
  "x".repeat(250),
  "é".repeat(120),
  "abcdefghij".repeat(30),
] as const;

const BLOB_LENGTHS = [0, 1, 5, 300] as const;
const COLOR_VALUES = ["RED", "GREEN", "BLUE"] as const;

function syncMarker(): Uint8Array {
  return Uint8Array.from({ length: 16 }, (_, i) => 0x30 + i);
}

// Scores include values a digest must tell apart: null (every 4th row),
// ordinary doubles, and, on rows 5, 10, 15, 25, ... (multiples of 5 that are
// not null), NaN, Infinity, -Infinity, and -0 in turn, 20 rows each.
const SPECIAL_SCORES = [NaN, Infinity, -Infinity, -0];

function row(i: number, payloadLength: number) {
  return {
    id: BigInt(i) * 1_000_003n - 500n,
    label: `row-${i}`,
    payload: Uint8Array.from(
      { length: payloadLength },
      (_, j) => (i + j) & 0xff,
    ),
    tags: Array.from({ length: i % 3 }, (_, j) => `t${j}`),
    attrs: new Map(Array.from({ length: i % 2 }, (_, j) => [`k${j}`, i - j])),
    score: i % 4 === 0 ? null : {
      double: i % 5 === 0 ? SPECIAL_SCORES[Math.floor(i / 20) % 4] : i / 7,
    },
    kind: i % 2 === 0 ? "A" : "B",
    hash: Uint8Array.of(i & 0xff, 1, 2, 3),
    previous: i === 0 ? null : { Hash: Uint8Array.of((i - 1) & 0xff, 1, 2, 3) },
    bigValue: 3_000_000_000n + BigInt(i),
    limits: new Map(
      Array.from({ length: (i % 3) + 1 }, (_, j) => [`k${j}`, i + j]),
    ),
    createdAt: new Date(1_700_000_000_000 + i * 60_000),
  };
}

function writeRows(
  count: number,
  payloadLength: number,
  blockSize: number,
): Uint8Array {
  const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1 << 20));
  const writer = new SyncAvroFileWriter(buffer, {
    schema: ROW_SCHEMA,
    syncMarker: syncMarker(),
    blockSize,
  });
  for (let i = 0; i < count; i++) {
    writer.append(row(i, payloadLength));
  }
  writer.close();
  return new Uint8Array(buffer.getBufferCopy());
}

/**
 * Offsets where a file's structure changes: the end of the header, then for
 * each block the end of its head, the middle of its sync marker, and its end.
 * Stops at the first part that does not parse, so it works on broken files.
 */
export function structureOffsets(bytes: Uint8Array): number[] {
  let header;
  try {
    header = parseHeader(bytes);
  } catch {
    return [];
  }
  if (isNeedMore(header)) {
    return [];
  }
  const offsets = [header.length];
  let offset = header.length;
  while (offset < bytes.length) {
    let head;
    try {
      head = parseBlockHead(bytes.subarray(offset), offset);
    } catch {
      break;
    }
    if (isNeedMore(head)) {
      break;
    }
    const dataEnd = offset + head.headLength + head.byteLength;
    const end = dataEnd + header.sync.length;
    if (end > bytes.length) {
      break;
    }
    offsets.push(
      offset + head.headLength,
      dataEnd + header.sync.length / 2,
      end,
    );
    offset = end;
  }
  return offsets;
}

function withByte(bytes: Uint8Array, index: number, value: number) {
  const copy = bytes.slice();
  copy[index] = value;
  return copy;
}

/** A header whose metadata values are raw bytes. */
function rawHeader(entries: [string, Uint8Array][]): Uint8Array {
  return Uint8Array.from([
    0x4f,
    0x62,
    0x6a,
    0x01,
    // An empty map is only its terminator.
    ...(entries.length === 0 ? [] : varint(entries.length)),
    ...entries.flatMap(([key, value]) => [
      ...avroString(key),
      ...varint(value.length),
      ...value,
    ]),
    0,
    ...syncMarker(),
  ]);
}

/** A block of the given head values and data, ended with the sync marker. */
function block(count: number, data: number[], byteLength = data.length) {
  return [...varint(count), ...varint(byteLength), ...data, ...syncMarker()];
}

/** One row of the all-primitives case, cycling through the value lists. */
function primitiveRow(i: number) {
  return {
    nothing: null,
    flag: i % 2 === 0,
    count: INT_VALUES[i % INT_VALUES.length]!,
    countDropped: INT_VALUES[(i + 3) % INT_VALUES.length]!,
    big: LONG_VALUES[i % LONG_VALUES.length]!,
    ratio: FLOAT_VALUES[i % FLOAT_VALUES.length]!,
    ratioDropped: FLOAT_VALUES[(i + 5) % FLOAT_VALUES.length]!,
    measure: DOUBLE_VALUES[i % DOUBLE_VALUES.length]!,
    blob: Uint8Array.from(
      { length: BLOB_LENGTHS[i % BLOB_LENGTHS.length]! },
      (_, j) => (i * 31 + j) & 0xff,
    ),
    text: TEXT_VALUES[i % TEXT_VALUES.length]!,
    color: COLOR_VALUES[i % COLOR_VALUES.length]!,
    digest: Uint8Array.of(i & 0xff, (i * 7) & 0xff, 0xa5, 0x5a),
  };
}

/** A row whose arrays and maps each hold more than two hundred items. */
function largeArrayRow() {
  const ints = Array.from(
    { length: 300 },
    (_, i) => INT_VALUES[i % INT_VALUES.length]!,
  );
  const longs = Array.from(
    { length: 257 },
    (_, i) => LONG_VALUES[i % LONG_VALUES.length]!,
  );
  const floats = Array.from(
    { length: 300 },
    (_, i) => FLOAT_VALUES[i % FLOAT_VALUES.length]!,
  );
  const doubles = Array.from(
    { length: 301 },
    (_, i) => DOUBLE_VALUES[i % DOUBLE_VALUES.length]!,
  );
  const flags = Array.from({ length: 300 }, (_, i) => i % 2 === 0);
  const texts = Array.from(
    { length: 211 },
    (_, i) =>
      i % 17 === 0
        ? TEXT_VALUES[Math.floor(i / 17) % TEXT_VALUES.length]!
        : `s-${i}`,
  );
  const blobs = Array.from(
    { length: 210 },
    (_, i) => Uint8Array.from({ length: i % 7 }, (_, j) => (i + j) & 0xff),
  );
  const byLong = new Map(
    Array.from(
      { length: 210 },
      (_, i) =>
        [`k-${i}`, LONG_VALUES[i % LONG_VALUES.length]!] as [string, bigint],
    ),
  );
  const byText = new Map(
    Array.from(
      { length: 210 },
      (_, i) =>
        [`k-${i}`, TEXT_VALUES[i % TEXT_VALUES.length]!] as [string, string],
    ),
  );
  return { ints, longs, floats, doubles, flags, texts, blobs, byLong, byText };
}

/** Empty, small, and large rows for the primitive-arrays case. */
function primitiveArrayRows() {
  return [
    {
      ints: [] as number[],
      longs: [] as bigint[],
      floats: [] as number[],
      doubles: [] as number[],
      flags: [] as boolean[],
      texts: [] as string[],
      blobs: [] as Uint8Array[],
      byLong: new Map<string, bigint>(),
      byText: new Map<string, string>(),
    },
    {
      ints: [0, -1, 42, 2147483647, -2147483648],
      longs: [
        0n,
        -1n,
        281474976710657n,
        9007199254740993n,
        9223372036854775807n,
        -9223372036854775808n,
      ],
      floats: [0, -0, 1.5, -2.75, NaN, Infinity, -Infinity],
      doubles: [0, -0, 3.141592653589793, -2.75, NaN, Infinity, -Infinity],
      flags: [true, false, true, true, false],
      texts: ["", "café", "日本語", "😀🚀", "plain"],
      blobs: [new Uint8Array(0), Uint8Array.of(0, 255, 1, 254)],
      byLong: new Map<string, bigint>([
        ["a", 281474976710657n],
        ["b", -9223372036854775808n],
        ["café", 9007199254740993n],
      ]),
      byText: new Map<string, string>([
        ["x", ""],
        ["y", "日本語😀"],
        ["z", "café"],
      ]),
    },
    largeArrayRow(),
  ];
}

/** Writes `rows` as one container file with a fixed sync marker. */
function writeRecords(schema: SchemaLike, rows: unknown[]): Uint8Array {
  const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1 << 20));
  const writer = new SyncAvroFileWriter(buffer, {
    schema,
    syncMarker: syncMarker(),
    blockSize: 1 << 20,
  });
  for (const row of rows) {
    writer.append(row);
  }
  writer.close();
  return new Uint8Array(buffer.getBufferCopy());
}

/** A positive-count array or map block holding `items`. */
function positiveBlock(itemCount: number, items: number[]): number[] {
  return [...varint(itemCount), ...items];
}

/** A negative-count block: negated count, byte size, then `items`. */
function negativeBlock(itemCount: number, items: number[]): number[] {
  return [...varint(-itemCount), ...varint(items.length), ...items];
}

/** One string map entry, as a key and a string value. */
function stringMapEntry(key: string, value: string): number[] {
  return [...avroString(key), ...avroString(value)];
}

/** Hand-builds two records whose array and map use several blocks each. */
function negativeCountBlocksFile(): Uint8Array {
  const first = [
    ...varint(1),
    ...positiveBlock(2, [...varint(10), ...varint(20)]),
    ...negativeBlock(3, [
      ...varint(-5),
      ...varint(281474976710657n),
      ...varint(7),
    ]),
    ...positiveBlock(1, varint(-9)),
    ...varint(0),
    ...positiveBlock(1, stringMapEntry("a", "one")),
    ...negativeBlock(2, [
      ...stringMapEntry("b", "two"),
      ...stringMapEntry("cc", "three"),
    ]),
    ...positiveBlock(1, stringMapEntry("dd", "four")),
    ...varint(0),
  ];
  const second = [
    ...varint(2),
    ...negativeBlock(2, [...varint(100), ...varint(200)]),
    ...varint(0),
    ...negativeBlock(1, stringMapEntry("x", "y")),
    ...positiveBlock(2, [
      ...stringMapEntry("z", "last"),
      ...stringMapEntry("café", "日本語"),
    ]),
    ...varint(0),
  ];
  const header = rawHeader([
    [
      "avro.schema",
      new TextEncoder().encode(JSON.stringify(NEGATIVE_BLOCK_SCHEMA)),
    ],
  ]);
  return Uint8Array.from([...header, ...block(2, [...first, ...second])]);
}

/** A header whose one metadata entry sits in a negative-count map block. */
function negativeCountHeader(sizeSign: number): Uint8Array {
  const value = new TextEncoder().encode('"int"');
  const body = [
    ...avroString("avro.schema"),
    ...varint(value.length),
    ...value,
  ];
  return Uint8Array.from([
    0x4f,
    0x62,
    0x6a,
    0x01,
    ...varint(-1),
    ...varint(sizeSign * body.length),
    ...body,
    0,
    ...syncMarker(),
    ...block(2, [...varint(1), ...varint(2)]),
  ]);
}

/** Writes three rows through the custom XOR codec. */
function customCodecFile(): Uint8Array {
  const buffer = new SyncInMemoryWritableBuffer(new ArrayBuffer(1 << 20));
  const writer = new SyncAvroFileWriter(buffer, {
    schema: CUSTOM_CODEC_SCHEMA,
    syncMarker: syncMarker(),
    codec: XOR_CODEC,
    blockSize: 1 << 20,
    encoders: CUSTOM_SYNC_ENCODERS,
  });
  const rows = [
    { id: 1n, flag: true, ratio: 1.5, label: "café" },
    { id: -2n, flag: false, ratio: -0, label: "日本語😀" },
    { id: 9007199254740993n, flag: true, ratio: NaN, label: "x".repeat(60) },
  ];
  for (const row of rows) {
    writer.append(row);
  }
  writer.close();
  return new Uint8Array(buffer.getBufferCopy());
}

/** Builds the corpus: the `test-data/` files plus generated edge cases. */
export async function goldenCases(): Promise<GoldenCase[]> {
  const weather = await Deno.readFile("test-data/weather.avro");
  const multi = writeRows(600, 5, 512);
  const [headerEnd, firstHeadEnd, , firstBlockEnd, , , secondBlockEnd] =
    structureOffsets(multi);
  // Stored, not written here, since zlib's output differs between Deno versions.
  // It holds rows 0 to 199, as writeRows does, in 256-byte blocks.
  const deflate = await Deno.readFile("test-data/multi-block-deflate.avro");
  const intHeader = rawHeader([
    ["avro.schema", new TextEncoder().encode('"int"')],
  ]);
  const encode = (text: string) => new TextEncoder().encode(text);
  const primitiveBytes = writeRecords(
    PRIMITIVE_SCHEMA,
    Array.from({ length: 20 }, (_, i) => primitiveRow(i)),
  );
  const arrayBytes = writeRecords(ARRAY_SCHEMA, primitiveArrayRows());
  const negativeBytes = negativeCountBlocksFile();
  const customCodecBytes = customCodecFile();

  return [
    { name: "weather", bytes: weather },
    {
      name: "weather-deflate",
      bytes: await Deno.readFile("test-data/weather-deflate.avro"),
    },
    {
      name: "weather-zstd",
      bytes: await Deno.readFile("test-data/weather-zstd.avro"),
    },
    {
      name: "sync-in-meta",
      bytes: await Deno.readFile("test-data/syncInMeta.avro"),
    },
    {
      name: "weather-reader-schema",
      bytes: weather,
      readerSchema: {
        type: "record",
        name: "test.Weather",
        fields: [
          { name: "station", type: "string" },
          { name: "temp", type: "int" },
        ],
      },
    },
    { name: "multi-block", bytes: multi },
    {
      name: "multi-block-reader-schema",
      bytes: multi,
      readerSchema: ROW_READER_SCHEMA,
    },
    { name: "multi-block-deflate", bytes: deflate },
    {
      name: "multi-block-deflate-reader-schema",
      bytes: deflate,
      readerSchema: ROW_READER_SCHEMA,
    },
    { name: "large-block", bytes: writeRows(3, 40_000, 1 << 20) },
    { name: "header-only", bytes: headerBytes([["avro.schema", '"int"']]) },
    {
      name: "zero-record-blocks",
      bytes: Uint8Array.from([
        ...intHeader,
        ...block(0, []),
        ...block(2, [...varint(1), ...varint(2)]),
        ...block(0, []),
      ]),
    },
    {
      name: "negative-block-count",
      bytes: Uint8Array.from([...intHeader, ...block(-1, varint(1))]),
    },
    {
      name: "negative-block-length",
      bytes: Uint8Array.from([...intHeader, ...block(1, varint(1), -1)]),
    },
    {
      name: "oversized-block-length",
      bytes: Uint8Array.from([
        ...intHeader,
        ...block(1, varint(1), 1_000_000),
      ]),
    },
    { name: "truncated-in-magic", bytes: multi.slice(0, 2) },
    { name: "truncated-in-header", bytes: multi.slice(0, headerEnd - 5) },
    { name: "truncated-at-header-end", bytes: multi.slice(0, headerEnd) },
    { name: "truncated-in-block-head", bytes: multi.slice(0, headerEnd + 1) },
    {
      name: "truncated-in-block-data",
      bytes: multi.slice(0, firstHeadEnd + 5),
    },
    {
      name: "truncated-in-block-sync",
      bytes: multi.slice(0, firstBlockEnd - 3),
    },
    { name: "truncated-last-byte", bytes: multi.slice(0, multi.length - 1) },
    {
      name: "corrupted-sync",
      bytes: withByte(
        multi,
        secondBlockEnd - 1,
        multi[secondBlockEnd - 1] ^ 0xff,
      ),
    },
    { name: "bad-magic", bytes: withByte(multi, 0, 0x00) },
    { name: "empty-metadata", bytes: rawHeader([]) },
    {
      name: "missing-schema",
      bytes: headerBytes([["avro.codec", "null"]]),
    },
    {
      name: "duplicate-metadata-key",
      bytes: rawHeader([
        ["avro.schema", encode('"string"')],
        ["avro.schema", encode('"int"')],
      ]),
    },
    {
      name: "non-utf8-metadata",
      bytes: rawHeader([
        ["avro.schema", encode('"int"')],
        ["user.bin", Uint8Array.of(0xff, 0xfe, 0x00, 0x80)],
      ]),
    },
    {
      name: "empty-codec",
      bytes: rawHeader([
        ["avro.schema", encode('"int"')],
        ["avro.codec", new Uint8Array(0)],
      ]),
    },
    {
      name: "invalid-schema-json",
      bytes: headerBytes([["avro.schema", "{not json"]]),
    },
    {
      name: "unknown-codec",
      bytes: headerBytes([["avro.schema", '"int"'], ["avro.codec", "snappy"]]),
    },
    {
      name: "trailing-garbage",
      bytes: Uint8Array.from([
        ...multi,
        ...new TextEncoder().encode("this is not a block"),
      ]),
    },
    { name: "all-primitives", bytes: primitiveBytes },
    {
      name: "all-primitives-reader-schema",
      bytes: primitiveBytes,
      readerSchema: PRIMITIVE_READER_SCHEMA,
    },
    { name: "primitive-arrays", bytes: arrayBytes },
    { name: "negative-count-blocks", bytes: negativeBytes },
    {
      name: "negative-count-blocks-reader-schema",
      bytes: negativeBytes,
      readerSchema: NEGATIVE_BLOCK_READER_SCHEMA,
    },
    {
      name: "custom-codec",
      bytes: customCodecBytes,
      decoders: CUSTOM_DECODERS,
      syncDecoders: CUSTOM_SYNC_DECODERS,
    },
    {
      name: "header-negative-count",
      bytes: negativeCountHeader(1),
    },
    {
      name: "header-negative-size",
      bytes: negativeCountHeader(-1),
    },
    {
      name: "proto-metadata-key",
      bytes: Uint8Array.from([
        ...rawHeader([
          ["avro.schema", encode('"int"')],
          ["__proto__", encode("kept")],
        ]),
        ...block(1, varint(42)),
      ]),
    },
    { name: "short-non-avro", bytes: encode("hello") },
    {
      name: "codec-to-string",
      bytes: Uint8Array.from([
        ...headerBytes(
          [["avro.schema", '"int"'], ["avro.codec", "toString"]],
          syncMarker(),
        ),
        ...block(1, varint(7)),
      ]),
    },
  ];
}
