/*
 * Changes valid data at random, and reads it in every way, with and without
 * generated code.
 *
 *   deno task interop:fuzz
 *
 * There is no right result for such data. But every way must have the same one,
 * which can be an error, and none can take long or need a deep stack.
 */
import process from "node:process";
import { check, printResult } from "./serialization/checks.ts";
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

/** Each has a process of its own, as the generator is for a whole process. */
const ENTRIES = {
  "generated code": "../../src/mod.ts",
  "no generated code": "../../src/mod_no_codegen.ts",
};

const peers = new Map<string, Peer>();
function getPeer(name: string, entry: string): Peer {
  let peer = peers.get(name);
  if (!peer) {
    peer = startPeer(process.execPath, [
      "run",
      "-A",
      "serialization/fuzz_peer.ts",
      `--entry=${entry}`,
    ]);
    peers.set(name, peer);
  }
  return peer;
}

/** Asks for the results of an input. Ends a process that takes too long. */
async function ask(name: string, entry: string, line: string): Promise<Answer> {
  const peer = getPeer(name, entry);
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
async function checkInput(seed: number, index: number, kind: string) {
  const line = JSON.stringify({ seed, index, kind });
  const firsts: Record<string, string> = {};
  let data: string | undefined;
  let groups: string | undefined;
  for (const [name, entry] of Object.entries(ENTRIES)) {
    let answer: Answer;
    try {
      answer = await ask(name, entry, line);
    } catch (error) {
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

let inputs = 0;
for (let seed = FROM; seed < TO; seed++) {
  for (let index = 0; index < VALUES_PER_SEED; index++, inputs++) {
    await checkInput(seed, index, "value");
  }
  for (let index = 0; index < FILES_PER_SEED; index++, inputs++) {
    await checkInput(seed, index, "file");
  }
}
for (const [name, peer] of peers) {
  await check(TO, `the end, ${name}`, () => peer.end(), undefined);
}
console.log(`${inputs} inputs`);
process.exit(printResult([]) ? 0 : 1);
