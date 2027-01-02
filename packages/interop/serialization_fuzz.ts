/*
 * Changes valid data at random, and reads it in every way, with and without
 * generated code.
 *
 *   deno task interop:fuzz
 *
 * There is no right result for such data. But every way must have the same one,
 * which can be an error, and none can take long or recurse without an end.
 */
import { availableParallelism } from "node:os";
import process from "node:process";
import {
  check,
  type ExpectedDifference,
  EXTRA_BYTES,
  printResult,
} from "./serialization/checks.ts";
import type { Answer } from "./serialization/fuzz_peer.ts";
import { FROM, TO } from "./serialization/library.ts";
import { type Peer, startPeer } from "./serialization/peer.ts";

const VALUES_PER_SEED = 60;
const FILES_PER_SEED = 30;
/**
 * For reading one input in all ways. Ten million empty items, which is the most
 * that is read, can take 2 seconds for one of them.
 */
const TIME_LIMIT = 60_000;
/**
 * In KB, where 984 is the default of V8. Each level of a value takes stack, as
 * the docs of the readers say, and a damaged block of 98 bytes had almost 3,000
 * levels (seed 1213228). With the default, about one of 20,000 seeds fails for
 * that. Recursion without an end still fails. A test of ArrayType checks how
 * many calls a level takes. The system has to allow more than this, which is
 * 8,192 on Linux and macOS.
 */
const STACK_SIZE = 3_900;

/**
 * The sync reader uses zlib, which ignores bytes after the compressed data of a
 * block. Outside Node, the async one uses DecompressionStream, which refuses
 * them. That stays as it is, see DeflateDecoder. fuzz_peer.ts checks that a
 * block really has such bytes, as any other error of only one of them is a bug.
 */
const EXPECTED_DIFFERENCES: ExpectedDifference[] = [{
  reason: "sync ignores bytes after the compressed data of a deflate block, " +
    "and async refuses them",
  matches: ({ what, got }) =>
    what.startsWith("a deflate file, async,") &&
    got === JSON.stringify(EXTRA_BYTES),
  // About one of 1,000 seeds has it, such as 2078.
  isRare: true,
}];

/** Each has a process of its own, as the generator is for a whole process. */
const ENTRIES = {
  "generated code": "../../src/mod.ts",
  "no generated code": "../../src/mod_no_codegen.ts",
};

/** The processes that read the inputs of one seed, each in its own way. */
type Peers = Map<string, Peer>;

function getPeer(peers: Peers, name: string, entry: string): Peer {
  let peer = peers.get(name);
  if (!peer) {
    peer = startPeer(process.execPath, [
      "run",
      "-A",
      `--v8-flags=--stack-size=${STACK_SIZE}`,
      "serialization/fuzz_peer.ts",
      `--entry=${entry}`,
    ]);
    peers.set(name, peer);
  }
  return peer;
}

/** Asks for the results of an input. Ends a process that takes too long. */
async function ask(
  peers: Peers,
  name: string,
  entry: string,
  line: string,
): Promise<Answer> {
  const peer = getPeer(peers, name, entry);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`no answer in ${TIME_LIMIT} ms`)),
      TIME_LIMIT,
    );
  });
  try {
    return JSON.parse(await Promise.race([peer.ask(line), timeout]));
  } catch (error) {
    peer.kill();
    peers.delete(name);
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

/** Reads one input, and checks that each way gives what the first does. */
async function checkInput(
  peers: Peers,
  seed: number,
  index: number,
  kind: string,
) {
  const line = JSON.stringify({ seed, index, kind });
  const firsts: Record<string, string> = {};
  let data: string | undefined;
  let groups: string | undefined;
  const answers = await Promise.all(
    Object.entries(ENTRIES).map(async ([name, entry]) => {
      try {
        return { name, answer: await ask(peers, name, entry, line) };
      } catch (error) {
        return { name, error };
      }
    }),
  );
  for (const { name, answer, error } of answers) {
    if (!answer) {
      await check(seed, `${line}, ${name}`, () => String(error), "an answer");
      continue;
    }
    data ??= answer.data;
    await check(seed, `the data, ${name}`, () => answer.data, data);
    const own = Object.keys(answer.groups).join();
    groups ??= own;
    await check(seed, `what was read, ${name}`, () => own, groups);
    for (const [group, ways] of Object.entries(answer.groups)) {
      for (const [way, result] of Object.entries(ways)) {
        firsts[group] ??= result;
        const isBad = result.startsWith("a bad error");
        await check(
          seed,
          `${group}, ${way}, ${name}`,
          () => isBad ? [result, line] : result,
          firsts[group],
        );
      }
    }
  }
}

/**
 * How many pairs of processes work at the same time. Both of a pair do the same
 * input at once, so each keeps two processors busy, and this process needs
 * little. Three or four pairs were not faster than two with 4 processors.
 */
const LANES = Math.ceil(availableParallelism() / 2);

let inputs = 0;
let next = FROM;

/** Does one seed after another, until none is left. */
async function work() {
  const peers: Peers = new Map();
  while (next < TO) {
    const seed = next++;
    for (let index = 0; index < VALUES_PER_SEED; index++, inputs++) {
      await checkInput(peers, seed, index, "value");
    }
    for (let index = 0; index < FILES_PER_SEED; index++, inputs++) {
      await checkInput(peers, seed, index, "file");
    }
  }
  for (const [name, peer] of peers) {
    await check(TO, `the end, ${name}`, () => peer.end(), undefined);
  }
}

await Promise.all(Array.from({ length: LANES }, work));
console.log(`${inputs} inputs`);
process.exit(printResult(EXPECTED_DIFFERENCES, "interop:fuzz") ? 0 : 1);
