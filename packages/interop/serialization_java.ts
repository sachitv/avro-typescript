/*
 * Writes and reads random data with this library and with Apache's for Java,
 * and compares the results. It needs a JDK (21 or later) and Maven:
 *
 *   deno task interop:serialization                     the fixed seeds
 *   deno task interop:serialization --from=900 --to=901  other seeds
 *   deno task interop:serialization --entry=../../src/mod_no_codegen.ts
 *
 * A difference that is known is in EXPECTED_DIFFERENCES, with its reason. With
 * the fixed seeds, it also fails when one of these does not happen any more.
 */
import { Buffer } from "node:buffer";
import { fork } from "node:child_process";
import { availableParallelism } from "node:os";
import process from "node:process";
import { SyncWritableTap } from "../../src/serialization/tap_sync.ts";
import {
  addFindings,
  check,
  checkFails,
  type ExpectedDifference,
  type Findings,
  getFindings,
  printResult,
} from "./serialization/checks.ts";
import {
  CODECS,
  DEFAULT,
  FROM,
  lib,
  readers,
  readFile,
  readSyncTap,
  readTap,
  TO,
  writeFile,
} from "./serialization/library.ts";
import { type Peer, PEERS } from "./serialization/peer.ts";
import {
  fromHex,
  type Options,
  toLibrary,
  toPlain,
  withoutNegativeZeros,
} from "./serialization/convert.ts";
import {
  type Case,
  FIRST_BRANCH_CASE,
  floatToHex,
  hasOnlySafeLongs,
  makeCase,
  NEGATIVE_ZERO_CASE,
  OTHER_LOGICAL_TYPE_CASE,
  OTHER_RECORD_CASE,
  type Plain,
  toHex,
} from "./serialization/generate.ts";

// deno-lint-ignore no-explicit-any
type Any = any;

/**
 * With more, the seeds are split over several processes, each with a program for
 * Java, as neither side uses more than one processor. One for each processor is
 * enough: on a runner with 4, 3,000 seeds took 57 s with 4 processes, 55 s with
 * 6 and 60 s with 8.
 *
 * With fewer, one process is enough: starting two takes a second or more, and
 * `interop:serialization:all` has three of them at the same time already.
 */
const SEEDS_PER_PROCESS = 200;

/** Each is known, and has a reason. */
const EXPECTED_DIFFERENCES: ExpectedDifference[] = [
  {
    reason: "Java expects more bytes than an array of a smaller type has, " +
      "such as one of float that it reads as double",
    matches: ({ what, expected }) =>
      what.startsWith("only Java cannot resolve") &&
      expected.includes("EOFException: Collection claims"),
  },
  {
    reason: "Java takes the long of [float, long] for a long, and not the " +
      "first branch that can read it",
    matches: ({ seed, what, got, expected }) => {
      if (seed !== FIRST_BRANCH_CASE.seed || !what.startsWith("resolve")) {
        return false;
      }
      const [branch, value] = JSON.parse(expected);
      return branch === 1 &&
        got === JSON.stringify([0, floatToHex(Number(value))]);
    },
  },
  {
    reason:
      "Java takes another record of a union if none has the right name, " +
      "and its fields fit",
    matches: ({ seed, what, got, expected }) =>
      seed === OTHER_RECORD_CASE.seed && what.startsWith("resolve") &&
      expected === "[1,[]]" &&
      got.startsWith("failed: Error: Cannot read a value of branch 1"),
  },
  {
    reason: "Java reads a value of a logical type as one of another, such as " +
      "milliseconds as microseconds",
    matches: ({ seed, what, got, expected }) =>
      seed === OTHER_LOGICAL_TYPE_CASE.seed && what.startsWith("resolve") &&
      OTHER_LOGICAL_TYPE_CASE.values.some((value) =>
        expected === JSON.stringify([0, String((value as Any)[1])])
      ) &&
      got.startsWith("failed: Error: Cannot read a value of branch 0"),
  },
  {
    reason: "Java reads bytes that are not UTF-8 as a string, with U+FFFD",
    matches: ({ what, got, expected }) =>
      what.startsWith("resolve") && expected.includes("\uFFFD") &&
      got.startsWith("failed: Error: Cannot read bytes as a string"),
  },
];

/** Checks all ways to write and read the values. Returns their bytes. */
async function checkOwn(
  { seed, schema, names, values }: Case,
  type: Any,
  options: Options,
): Promise<string[]> {
  const name = `${options.wrapUnions}, ${options.longEncoding}`;
  const plain = (value: unknown) =>
    toPlain(schema, value, type, names, options);
  const encoded: string[] = [];
  for (const expected of values) {
    const value = toLibrary(schema, expected, type, names, options) as Any;
    const bytes = new Uint8Array(type.toSyncBuffer(value));
    const hex = toHex(bytes);
    encoded.push(hex);
    const same = (what: string, run: () => unknown, expected: unknown) =>
      check(seed, `${what} (${name})`, run, expected);
    await same("isValid", () => type.isValid(value), true);
    await same(
      "toBuffer",
      async () => toHex(new Uint8Array(await type.toBuffer(value))),
      hex,
    );
    await same("encodeInto", () => {
      const target = new Uint8Array(bytes.length + 6);
      const length = type.encodeInto(value, target, 3);
      return toHex(target.subarray(3, 3 + length));
    }, hex);
    await same("write", async () => {
      const buffer = new ArrayBuffer(bytes.length);
      await type.write(new lib.WritableTap(buffer), value);
      return toHex(new Uint8Array(buffer));
    }, hex);
    await same("writeSync", () => {
      const buffer = new ArrayBuffer(bytes.length);
      const target = new lib.SyncInMemoryWritableBuffer(buffer);
      type.writeSync(new SyncWritableTap(target), value);
      return toHex(new Uint8Array(buffer));
    }, hex);
    for (const [what, read] of Object.entries(readers(type, bytes))) {
      await same(what, async () => plain(await read()), expected);
    }
    await same("skip", () => skip(type, bytes), bytes.length);
    await same("skipSync", () => skipSync(type, bytes), bytes.length);
  }
  return encoded;
}

async function skip(type: Any, bytes: Uint8Array): Promise<number> {
  const tap = readTap(bytes);
  await type.skip(tap);
  return tap.getPos();
}

function skipSync(type: Any, bytes: Uint8Array): number {
  const tap = readSyncTap(bytes);
  type.skipSync(tap);
  return tap.getPos();
}

/** Checks what Java makes of the same values, and of our bytes. */
async function checkJava(
  { seed, schema, names, values, reader, readerNames }: Case,
  type: Any,
  encoded: string[],
  java: Any,
): Promise<void> {
  const same = (what: string, run: () => unknown, expected: unknown) =>
    check(seed, what, run, expected);
  const plain = (value: unknown) =>
    toPlain(schema, value, type, names, DEFAULT);
  if (java.error) {
    await same("Java", () => java.error, undefined);
    return;
  }
  await same("the bytes of both", () => encoded, java.encoded);
  await same("Java reads our bytes", () => java.decoded, values);
  await same(
    "Java reads our schema",
    () => java.canonicalOfOutput,
    java.canonical,
  );
  for (const [i, hex] of java.inBlocks.entries()) {
    const bytes = fromHex(hex);
    for (const [what, read] of Object.entries(readers(type, bytes))) {
      await same(
        `we read Java's blocks with ${what}`,
        async () => plain(await read()),
        values[i],
      );
    }
    await same("we skip Java's blocks", async () => [
      await skip(type, bytes),
      skipSync(type, bytes),
    ], [bytes.length, bytes.length]);
  }
  for (const codec of CODECS) {
    const file = new Uint8Array(Buffer.from(java.files[codec], "base64"));
    for (const isSync of [true, false]) {
      await same(
        `we read Java's ${codec} file, ${isSync ? "sync" : "async"}`,
        async () => (await readFile(file, isSync)).map(plain),
        values,
      );
    }
    await same(
      `Java reads our ${codec} file`,
      () => java.fileValues[codec],
      values,
    );
  }
  // Java puts -0 before 0, and for this library they are equal. So it compares
  // the values with 0 in place of -0, and this library those with -0.
  for (const [i, order] of java.order.entries()) {
    const [a, b] = [values[i], values[i + 1]].map((value) =>
      toLibrary(schema, value, type, names, DEFAULT)
    );
    const [x, y] = [encoded[i], encoded[i + 1]].map(fromHex);
    if (typeof order !== "number") {
      // Such as a schema with a map, which has no order.
      await checkFails(
        seed,
        "only Java cannot compare",
        () => type.compare(a, b),
        order.error,
      );
      continue;
    }
    await same("compare", () => Math.sign(type.compare(a, b)), order);
    await same(
      "match",
      async () => Math.sign(await type.match(readTap(x), readTap(y))),
      order,
    );
    await same(
      "matchSync",
      () => Math.sign(type.matchSync(readSyncTap(x), readSyncTap(y))),
      order,
    );
  }
  await checkResolution({ type, reader, readerNames, seed, encoded, java });
}

/** Checks reading with the other schema, which can also fail in both. */
async function checkResolution(
  { type, reader, readerNames, seed, encoded, java }:
    & Pick<Case, "seed" | "reader" | "readerNames">
    & { type: Any; encoded: string[]; java: Any },
): Promise<void> {
  let readerType: Any;
  let resolver: Any;
  let error: unknown;
  try {
    readerType = lib.createType(reader, DEFAULT);
    resolver = readerType.createResolver(type);
  } catch (caught) {
    error = caught;
  }
  for (const [i, hex] of encoded.entries()) {
    const expected = java.resolved.error ? java.resolved : java.resolved[i];
    const results = resolver === undefined
      ? { createResolver: () => Promise.reject(error) }
      : readers(resolver, fromHex(hex));
    for (const [what, read] of Object.entries(results)) {
      const run = async () =>
        toPlain(reader, await read(), readerType, readerNames, DEFAULT);
      if (expected?.error) {
        await checkFails(
          seed,
          `only Java cannot resolve, ${what}`,
          run,
          expected.error,
        );
      } else {
        await check(seed, `resolve, ${what}`, run, expected);
      }
    }
  }
}

async function runCase(
  test: Case,
  java: Peer,
): Promise<void> {
  const { seed, schema, names, values } = test;
  const type = lib.createType(schema, DEFAULT) as Any;
  const encoded = await checkOwn(test, type, DEFAULT);

  for (const wrapUnions of ["always", "auto"] as const) {
    for (const longEncoding of ["bigint", "number"] as const) {
      const options = { wrapUnions, longEncoding };
      const isDefault = wrapUnions === "always" && longEncoding === "bigint";
      if (!isDefault && (longEncoding === "bigint" || hasOnlySafeLongs(seed))) {
        const other = lib.createType(schema, options);
        await check(
          seed,
          `the bytes with ${wrapUnions}, ${longEncoding}`,
          () => checkOwn(test, other, options),
          encoded,
        );
      }
    }
  }

  const library = values.map((value: Plain) =>
    toLibrary(schema, value, type, names, DEFAULT)
  );
  const files: Record<string, string> = {};
  for (const codec of CODECS) {
    const file = await writeFile(schema, library, codec, false);
    files[codec] = Buffer.from(file).toString("base64");
    await check(
      seed,
      `the ${codec} file of the sync writer`,
      async () => {
        const other = await writeFile(schema, library, codec, true);
        // The two deflate implementations can give other bytes.
        return codec === "deflate"
          ? (await readFile(other, true)).map((value) =>
            toPlain(schema, value, type, names, DEFAULT)
          )
          : Buffer.from(other).toString("base64");
      },
      codec === "deflate" ? values : files[codec],
    );
  }
  await checkJava(
    test,
    type,
    encoded,
    JSON.parse(
      await java.ask(JSON.stringify({
        schema,
        reader: test.reader,
        output: type,
        values,
        comparable: values.map((value) =>
          withoutNegativeZeros(schema, value, names)
        ),
        encoded,
        files,
      })),
    ),
  );
}

/** Returns the task that runs this in the same way. */
function getTask(): string {
  if (process.env.DENO_V8_FLAGS?.includes("disallow-code-generation")) {
    return "interop:serialization:refused";
  }
  return process.argv.some((arg) => arg.endsWith("mod_no_codegen.ts"))
    ? "interop:serialization:no-codegen"
    : "interop:serialization";
}

/** Compares the seeds in this process, with a program for Java of its own. */
async function compare(): Promise<void> {
  const java = PEERS.java();
  if (FROM === 0) {
    await runCase(FIRST_BRANCH_CASE, java);
    await runCase(OTHER_RECORD_CASE, java);
    await runCase(OTHER_LOGICAL_TYPE_CASE, java);
    await runCase(NEGATIVE_ZERO_CASE, java);
  }
  for (let seed = FROM; seed < TO; seed++) {
    await check(
      seed,
      "the case",
      () => runCase(makeCase(seed), java),
      undefined,
    );
    if (java.hasEnded()) {
      console.log(`The peer ended at seed ${seed}. The others were not done.`);
      break;
    }
  }
  await check(TO, "the end", () => java.end(), undefined);
}

/** Lets a process compare some of the seeds, and takes what it has found. */
async function compareIn(from: number, to: number): Promise<void> {
  const args = [...process.argv.slice(2), `--from=${from}`, `--to=${to}`];
  const worker = fork(process.argv[1], args);
  let found: Findings | undefined;
  worker.on("message", (message) => found = message as Findings);
  await check(
    from,
    `the process for the seeds ${from} to ${to - 1}`,
    () => new Promise((resolve) => worker.on("exit", resolve)),
    0,
  );
  await check(from, "its findings", () => found !== undefined, true);
  if (found) {
    addFindings(found);
  }
}

if (process.send) {
  await compare();
  process.send(getFindings(), () => process.exit(0));
} else {
  const count = Math.min(
    availableParallelism(),
    Math.ceil((TO - FROM) / SEEDS_PER_PROCESS),
  );
  if (count === 1) {
    await compare();
  } else {
    const bounds = Array.from(
      { length: count + 1 },
      (_, i) => FROM + Math.round((TO - FROM) * i / count),
    );
    await Promise.all(
      bounds.slice(1).map((to, i) => compareIn(bounds[i], to)),
    );
  }
  const isFine = printResult(EXPECTED_DIFFERENCES, getTask());
  process.exit(isFine ? 0 : 1);
}
