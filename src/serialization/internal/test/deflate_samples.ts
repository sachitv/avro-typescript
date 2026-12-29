/** Data for the tests of the synchronous deflate code. */

/** Numbers from 0 up to 1 that are the same for the same seed. */
export function seededRandom(seed: number): () => number {
  let state = seed;
  return () => {
    // The generator of Park and Miller.
    state = state * 48271 % 2147483647;
    return state / 2147483647;
  };
}

/** Bytes that cannot be compressed. */
export function randomBytes(length: number, seed: number): Uint8Array {
  const random = seededRandom(seed);
  return Uint8Array.from({ length }, () => random() * 256);
}

/** Words in a random order, which compress about as well as text. */
export function randomText(length: number, seed: number): Uint8Array {
  const random = seededRandom(seed);
  const words = "the reader of a file finds each block and its records in turn"
    .split(" ");
  let text = "";
  while (text.length < length) {
    text += `${words[Math.floor(random() * words.length)]} `;
  }
  return new TextEncoder().encode(text.slice(0, length));
}

/** Zeros, with the same 300 bytes at the start and `distance` bytes later. */
export function repeatedAt(distance: number): Uint8Array {
  const data = new Uint8Array(distance + 300);
  data.set(randomBytes(300, 1), 0);
  data.set(randomBytes(300, 1), distance);
  return data;
}

/** Data of every kind that the format treats in its own way. */
export const SAMPLES: Readonly<Record<string, Uint8Array>> = {
  "empty input": new Uint8Array(0),
  "one byte": Uint8Array.of(7),
  "text": randomText(20_000, 1),
  "incompressible data": randomBytes(20_000, 1),
  "a long run": new Uint8Array(100_000).fill(97),
  "a match of the greatest length, 258": new Uint8Array(259).fill(97),
  "a match at the greatest distance, 32768": repeatedAt(32768),
  "text of more than 64 KiB": randomText(150_000, 2),
  "incompressible data of more than 64 KiB": randomBytes(150_000, 2),
  "text, incompressible data and text": new Uint8Array([
    ...randomText(70_000, 3),
    ...randomBytes(70_000, 3),
    ...randomText(70_000, 4),
  ]),
};
