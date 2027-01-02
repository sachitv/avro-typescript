/*
 * Writes test-data/interop/files: the same values, written by Apache's libraries
 * for Java, C++ and Python. src/test/interop_files.test.ts reads them.
 *
 *   deno task interop:golden
 */
import { Buffer } from "node:buffer";
import { mkdir, writeFile as writeToDisk } from "node:fs/promises";
import process from "node:process";
import { fromHex, toLibrary } from "./serialization/convert.ts";
import { type Plain, toHex } from "./serialization/generate.ts";
import { DEFAULT, lib, writeFile } from "./serialization/library.ts";
import { PEERS } from "./serialization/peer.ts";

const SCHEMA = {
  type: "record",
  name: "Everything",
  namespace: "interop",
  fields: [
    { name: "null_", type: "null" },
    { name: "boolean_", type: "boolean" },
    { name: "int_", type: "int" },
    { name: "long_", type: "long" },
    { name: "float_", type: "float" },
    { name: "double_", type: "double" },
    { name: "bytes_", type: "bytes" },
    { name: "string_", type: "string" },
    { name: "fixed_", type: { type: "fixed", name: "Four", size: 4 } },
    {
      name: "enum_",
      type: { type: "enum", name: "Color", symbols: ["RED", "GREEN", "BLUE"] },
    },
    { name: "array_", type: { type: "array", items: "int" } },
    { name: "map_", type: { type: "map", values: "long" } },
    { name: "union_", type: ["null", "string", "interop.Four"] },
    { name: "next", type: ["null", "interop.Everything"] },
  ],
};

// As generate.ts has them: floats by their bits, and unions with an index.
const END: Plain = [
  null,
  false,
  0,
  "0",
  "00000000",
  "0000000000000000",
  "",
  "",
  "00000000",
  "RED",
  [],
  [],
  [0, null],
  [0, null],
];
const VALUES: Plain[] = [
  END,
  [
    null,
    true,
    2147483647,
    "9223372036854775807",
    "3fc00000", // 1.5
    "c059000000000000", // -100
    "00ff80",
    "ä€😀",
    "01020304",
    "BLUE",
    [1, -1, 300],
    [["a", "1"], ["ü", "-5"]],
    [1, "text"],
    [1, END],
  ],
  [
    null,
    true,
    -2147483648,
    "-9223372036854775808",
    "ff800000", // -Infinity
    "7ff8000000000000", // NaN
    "61",
    "x".repeat(200),
    "ffffffff",
    "GREEN",
    Array.from({ length: 100 }, (_, i) => i),
    [["key", "0"]],
    [2, "0a0b0c0d"],
    [0, null],
  ],
];

// deno-lint-ignore no-explicit-any
const type = lib.createType(SCHEMA as any, DEFAULT) as any;
const names = new Map(
  ["Four", "Everything"].map((name) => [
    `interop.${name}`,
    name === "Four"
      ? SCHEMA.fields.find((field) => field.name === "fixed_")!.type
      : SCHEMA,
  ]),
);
const values = VALUES.map((value) =>
  toLibrary(SCHEMA, value, type, names, DEFAULT)
);
const files: Record<string, string> = {};
for (const codec of ["null", "deflate"]) {
  const file = await writeFile(SCHEMA, values, codec, true);
  files[codec] = Buffer.from(file).toString("base64");
}
const test = {
  schema: SCHEMA,
  reader: SCHEMA,
  output: SCHEMA,
  names: Object.fromEntries(names),
  values: VALUES,
  comparable: [],
  encoded: values.map((value) =>
    toHex(new Uint8Array(type.toSyncBuffer(value)))
  ),
  files,
};

const java = PEERS.java();
const python = PEERS.python();
const cpp = PEERS.cpp();
const results: Record<string, Record<string, string>> = {
  java: JSON.parse(await java.ask(JSON.stringify(test))).files,
  python: JSON.parse(await python.ask(JSON.stringify(test))).written,
  cpp: {},
};
for (const [codec, file] of Object.entries(files)) {
  const hex = toHex(Buffer.from(file, "base64"));
  const written = await cpp.ask(`file ${hex} ${codec}`);
  if (written.startsWith("!")) {
    throw new Error(`C++ cannot read the ${codec} file: ${written}`);
  }
  results.cpp[codec] = Buffer.from(fromHex(written)).toString("base64");
}
await Promise.all([java, python, cpp].map((peer) => peer.end()));

const folder = new URL("../../test-data/interop/files/", import.meta.url);
await mkdir(folder, { recursive: true });
for (const [name, written] of Object.entries(results)) {
  for (const codec of ["null", "deflate"]) {
    const file = Buffer.from(written[codec], "base64");
    await writeToDisk(new URL(`${name}-${codec}.avro`, folder), file);
    console.log(`${name}-${codec}.avro: ${file.length} bytes`);
  }
}
process.exit(0);
