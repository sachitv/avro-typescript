import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { schemaText } from "../schema_text.ts";

/** A seeded generator, so that a failure can be repeated. */
function randomNumbers(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state * 48271) % 2147483647;
    return state / 2147483647;
  };
}

/** Values without -0, among them those that JSON cannot hold. */
const LEAVES: unknown[] = [
  0,
  1,
  -1.5,
  1e300,
  5e-324,
  NaN,
  -Infinity,
  "",
  "-0",
  '"\\\n\u0000\u2028\ud800é😀',
  true,
  false,
  null,
  undefined,
  () => 0,
  new Date(0),
  // Holes only.
  new Array(2),
  { toJSON: () => [1] },
];

const KEYS = ["a", "b", "2", "1", "toJSON", "__proto__", 'q"\n', ""];

function randomTree(random: () => number, depth: number): unknown {
  const pick = (from: unknown[]) => from[Math.floor(random() * from.length)];
  const shape = depth === 0 ? 0 : Math.floor(random() * 3);
  if (shape === 0) {
    return pick(LEAVES);
  }
  const children = Array.from(
    { length: Math.floor(random() * 5) },
    () => randomTree(random, depth - 1),
  );
  if (shape === 1) {
    return children;
  }
  return Object.fromEntries(children.map((child) => [pick(KEYS), child]));
}

describe("schemaText", () => {
  it("writes -0 as -0.0", () => {
    assertEquals(schemaText(-0), "-0.0");
  });

  it("writes -0 as -0.0 inside objects and arrays", () => {
    assertEquals(
      schemaText({ a: [-0, { b: -0 }], c: 0 }),
      '{"a":[-0.0,{"b":-0.0}],"c":0}',
    );
  });

  it("keeps the sign in what a toJSON method gives", () => {
    assertEquals(schemaText({ toJSON: () => [-0] }), "[-0.0]");
  });

  it("keeps the sign beside a property called toJSON", () => {
    assertEquals(schemaText({ toJSON: -0 }), '{"toJSON":-0.0}');
  });

  it("leaves out an undefined property", () => {
    assertEquals(schemaText({ a: undefined, b: -0 }), '{"b":-0.0}');
  });

  it("writes an undefined item as null", () => {
    assertEquals(schemaText([undefined, -0]), "[null,-0.0]");
  });

  it("writes a hole in an array as null", () => {
    const sparse = new Array(3);
    sparse[1] = -0;
    assertEquals(schemaText(sparse), "[null,-0.0,null]");
  });

  it("writes the same text as JSON.stringify for values without -0", () => {
    const random = randomNumbers(20261229);
    for (let count = 0; count < 20000; count++) {
      const tree = { tree: randomTree(random, 4) };
      assertEquals(schemaText(tree), JSON.stringify(tree));
    }
  });
});
