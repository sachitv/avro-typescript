import { assertEquals } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import { readLifecycle } from "./read_golden.ts";

describe("readLifecycle", () => {
  it("records a getHeader that fails after stopping early", async () => {
    const records = [1, 2, 3, 4, 5, 6];
    const lifecycle = await readLifecycle(() => {
      const iterator = records.values();
      return {
        getHeader: () => Promise.reject(new Error("closed")),
        iterRecords: () => ({
          next: () => Promise.resolve(iterator.next()),
          [Symbol.asyncIterator]() {
            return this;
          },
        }),
      };
    }, { name: "fake", bytes: new Uint8Array(0) });

    assertEquals(lifecycle, {
      readTwice: [6, 0],
      stopEarly: { again: 1, header: false },
    });
  });

  it("calls getHeader after stopping early, before resuming", async () => {
    const calls: string[] = [];
    const records = [1, 2, 3, 4, 5, 6];
    const lifecycle = await readLifecycle(() => {
      const iterator = records.values();
      return {
        getHeader: () => {
          calls.push("header");
          return Promise.resolve({
            magic: new Uint8Array(0),
            meta: new Map<string, Uint8Array>(),
            sync: new Uint8Array(0),
          });
        },
        iterRecords: () => {
          calls.push("iter");
          return {
            next: () => Promise.resolve(iterator.next()),
            [Symbol.asyncIterator]() {
              return this;
            },
          };
        },
      };
    }, { name: "fake", bytes: new Uint8Array(0) });

    assertEquals(lifecycle, {
      readTwice: [6, 0],
      stopEarly: { again: 1, header: true },
    });
    assertEquals(calls.at(-2), "header");
    assertEquals(calls.at(-1), "iter");
  });
});
