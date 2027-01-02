/*
 * Lets Apache's libraries for C++ and Python read random data of this library,
 * and reads the files that they write.
 *
 *   deno task interop:cpp       after interop:install:cpp
 *   deno task interop:python    after interop:install:python
 *
 * They only see values and files. C++ is not reliable with another version of a
 * schema and can crash, and Java covers that.
 */
import { Buffer } from "node:buffer";
import process from "node:process";
import {
  check,
  type ExpectedDifference,
  printResult,
} from "./serialization/checks.ts";
import { fromHex, toLibrary, toPlain } from "./serialization/convert.ts";
import {
  type Case,
  makeCase,
  type Plain,
  type Schema,
  toHex,
} from "./serialization/generate.ts";
import {
  DEFAULT,
  FROM,
  lib,
  OTHER,
  readFile,
  TO,
  writeFile,
} from "./serialization/library.ts";
import { PEERS } from "./serialization/peer.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/** The codecs of this library. */
const CODECS = ["null", "deflate"];

/** What a test needs from a case. */
interface Data {
  test: Case;
  type: Any;
  encoded: string[];
  /** A file for each codec. */
  files: Record<string, Uint8Array>;
}

/** Checks that we read a file of another library, in both ways. */
async function checkFile({ test, type }: Data, what: string, file: Uint8Array) {
  const { seed, schema, names, values } = test;
  for (const isSync of [true, false]) {
    await check(
      seed,
      `we read a ${what} file, ${isSync ? "sync" : "async"}`,
      async () =>
        (await readFile(file, isSync)).map((value) =>
          toPlain(schema, value, type, names, DEFAULT)
        ),
      values,
    );
  }
}

/** C++ reads each value and file, and writes it again. */
function startCpp() {
  const peer = PEERS.cpp();
  return {
    async run(data: Data): Promise<void> {
      const { test: { seed, schema }, encoded, files } = data;
      const text = toHex(new TextEncoder().encode(JSON.stringify(schema)));
      const words = encoded.map((hex) => hex || "-");
      await check(
        seed,
        "C++ reads and writes our values",
        async () =>
          (await peer.ask(["values", text, ...words].join(" "))).split(" "),
        words,
      );
      for (const [codec, file] of Object.entries(files)) {
        const written = await peer.ask(`file ${toHex(file)} ${codec}`);
        if (written.startsWith("!")) {
          await check(seed, `C++ reads our ${codec} file`, () => written, "");
          continue;
        }
        const size = encoded.every((hex) => hex === "") ? " without bytes" : "";
        await checkFile(data, `${codec} C++${size}`, fromHex(written));
      }
    },
    hasEnded: peer.hasEnded,
    end: peer.end,
  };
}

function startPython() {
  const peer = PEERS.python();
  let skipped = 0;
  return {
    async run(data: Data): Promise<void> {
      const { test: { seed, schema, names, values }, encoded, files } = data;
      const result = JSON.parse(
        await peer.ask(JSON.stringify({
          schema,
          names: Object.fromEntries(names),
          values,
          encoded,
          files: Object.fromEntries(
            Object.entries(files).map(([codec, file]) => [
              codec,
              Buffer.from(file).toString("base64"),
            ]),
          ),
        })),
      );
      const isFine = (what: string, error: unknown) =>
        check(seed, `Python reads our ${what}`, () => error, null);
      await isFine("schema", result.error ?? null);
      if (result.error) {
        return;
      }
      await isFine("values", result.values);
      for (const [codec, error] of Object.entries(result.files)) {
        await isFine(`${codec} file`, error);
      }
      if (!result.written) {
        skipped++;
        return;
      }
      for (const [codec, error] of Object.entries(result.writes)) {
        await check(seed, `Python writes a ${codec} file`, () => error, null);
      }
      for (const [codec, file] of Object.entries(result.written)) {
        await checkFile(
          data,
          `${codec} Python`,
          new Uint8Array(Buffer.from(file as string, "base64")),
        );
      }
    },
    hasEnded: peer.hasEnded,
    async end() {
      console.log(
        `${skipped} seeds without files of Python, which takes another branch of a union`,
      );
      await peer.end();
    },
  };
}

const LIBRARIES: Record<string, {
  start: typeof startCpp;
  expected: ExpectedDifference[];
}> = {
  cpp: {
    start: startCpp,
    expected: [{
      // Ours has the two bytes of an empty stream.
      reason: "C++ writes nothing for deflate if the values have no bytes",
      matches: ({ what, got }) =>
        what.startsWith("we read a deflate C++ without bytes file") &&
        /unexpected end of file|incomplete deflate stream/.test(got),
    }],
  },
  python: {
    start: startPython,
    expected: [{
      // The sync reader ignores them. See DeflateDecoder.
      reason: "Python's deflate blocks end with a part of a checksum",
      matches: ({ what, got }) =>
        what === "we read a deflate Python file, async" &&
        got.includes("failed to write whole buffer"),
    }],
  },
};

/**
 * Returns a case without logical types. Python makes other values of them, and
 * cannot do so for all dates.
 */
function withoutLogicalTypes(test: Case): Case {
  const strip = (schema: Schema): Schema => {
    if (Array.isArray(schema)) {
      return schema.map(strip);
    }
    if (typeof schema !== "object") {
      return schema;
    }
    const { logicalType: _, precision: _p, scale: _s, ...others } = schema;
    for (const key of ["type", "items", "values"]) {
      if (key in others) {
        others[key] = strip(others[key]);
      }
    }
    if (others.fields) {
      others.fields = others.fields.map(strip);
    }
    return others;
  };
  const names = [...test.names].map(([name, schema]) =>
    [name, strip(schema)] as const
  );
  return { ...test, schema: strip(test.schema), names: new Map(names) };
}

const library = LIBRARIES[OTHER];
if (!library) {
  throw new Error(`Use --with=${Object.keys(LIBRARIES).join(" or --with=")}.`);
}
const peer = library.start();
for (let seed = FROM; seed < TO; seed++) {
  await check(seed, "the case", async () => {
    const test = withoutLogicalTypes(makeCase(seed));
    const type = lib.createType(test.schema, DEFAULT) as Any;
    const values = test.values.map((value: Plain) =>
      toLibrary(test.schema, value, type, test.names, DEFAULT)
    );
    const files: Record<string, Uint8Array> = {};
    for (const codec of CODECS) {
      files[codec] = await writeFile(test.schema, values, codec, false);
    }
    await peer.run({
      test,
      type,
      encoded: values.map((value) =>
        toHex(new Uint8Array(type.toSyncBuffer(value)))
      ),
      files,
    });
  }, undefined);
  if (peer.hasEnded()) {
    console.log(`The peer ended at seed ${seed}. The others were not done.`);
    break;
  }
}
await check(TO, "the end", () => peer.end(), undefined);
process.exit(printResult(library.expected) ? 0 : 1);
