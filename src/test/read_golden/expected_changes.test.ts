import { assertEquals, assertThrows } from "@std/assert";
import { describe, it } from "@std/testing/bdd";
import {
  applyExpectedChanges,
  applyExpectedLifecycleChanges,
} from "./expected_changes.ts";
import type { GoldenResults, Outcome } from "./read_golden.ts";

describe("applyExpectedChanges", () => {
  const outcome = (recordCount: number): Outcome => ({
    recordCount,
    recordsDigest: "d",
  });
  const results = (): GoldenResults => ({
    a: { x: outcome(1), y: outcome(1) },
    b: { x: outcome(2) },
  });

  it("returns the results unchanged when no change is expected", () => {
    assertEquals(applyExpectedChanges(results(), []), results());
  });

  it("replaces fields on the named inputs, or all inputs of the case", () => {
    const changed = applyExpectedChanges(results(), [
      {
        reason: "test",
        case: "a",
        inputs: ["y"],
        outcome: { error: { name: "E", message: "m" } },
      },
      { reason: "test", case: "b", outcome: { recordCount: 3 } },
    ]);

    assertEquals(changed, {
      a: {
        x: outcome(1),
        y: { ...outcome(1), error: { name: "E", message: "m" } },
      },
      b: { x: outcome(3) },
    });
  });

  it("removes fields a change says are no longer reported", () => {
    const withError = results();
    withError.a.x = {
      ...outcome(1),
      header: "h",
      error: { name: "E", message: "m" },
    };

    const changed = applyExpectedChanges(withError, [
      { reason: "test", case: "a", inputs: ["x"], remove: ["error", "header"] },
    ]);

    assertEquals(changed.a.x, outcome(1));
    assertEquals(Object.keys(changed.a.x), ["recordCount", "recordsDigest"]);
  });

  it("leaves the recorded results unchanged", () => {
    const recorded = results();
    applyExpectedChanges(recorded, [
      { reason: "test", case: "a", outcome: { recordCount: 9 } },
    ]);
    assertEquals(recorded, results());
  });

  it("refuses a change that names an unknown case or input", () => {
    assertThrows(
      () =>
        applyExpectedChanges(results(), [
          { reason: "test", case: "c", outcome: {} },
        ]),
      Error,
      "unknown case: c",
    );
    assertThrows(
      () =>
        applyExpectedChanges(results(), [
          { reason: "test", case: "a", inputs: ["z"], outcome: {} },
        ]),
      Error,
      "unknown input: a/z",
    );
  });

  it("refuses a change that does not change anything", () => {
    assertThrows(
      () =>
        applyExpectedChanges(results(), [
          {
            reason: "test",
            case: "a",
            inputs: ["x"],
            outcome: { recordCount: 1 },
          },
        ]),
      Error,
      "does not change",
    );
    assertThrows(
      () =>
        applyExpectedChanges(results(), [
          { reason: "test", case: "a", outcome: {} },
        ]),
      Error,
      "does not change",
    );
    assertThrows(
      () =>
        applyExpectedChanges(results(), [
          { reason: "test", case: "a", inputs: ["x"], remove: ["error"] },
        ]),
      Error,
      "does not change",
    );
  });

  it("refuses a change that only restates fields in another key order", () => {
    const recorded = results();
    recorded.a.x = {
      ...outcome(1),
      error: { name: "E", message: "m" },
    };
    assertThrows(
      () =>
        applyExpectedChanges(recorded, [
          {
            reason: "test",
            case: "a",
            inputs: ["x"],
            outcome: {
              recordsDigest: "d",
              recordCount: 1,
              error: { message: "m", name: "E" },
            },
          },
        ]),
      Error,
      "does not change",
    );
  });
});

describe("applyExpectedLifecycleChanges", () => {
  const recorded = () => ({
    x: {
      readTwice: [3, 0] as [number, number],
      stopEarly: { again: 0, header: true },
    },
    y: {
      readTwice: [3, 0] as [number, number],
      stopEarly: { again: 0, header: true },
    },
  });

  it("returns the lifecycles unchanged when no change is expected", () => {
    assertEquals(applyExpectedLifecycleChanges(recorded(), []), recorded());
  });

  it("replaces fields on the named inputs, or all inputs", () => {
    const changed = applyExpectedLifecycleChanges(recorded(), [
      { reason: "test", inputs: ["y"], lifecycle: { readTwice: [3, 3] } },
      {
        reason: "test",
        lifecycle: { stopEarly: { again: 3, header: true } },
      },
    ]);

    assertEquals(changed, {
      x: { readTwice: [3, 0], stopEarly: { again: 3, header: true } },
      y: { readTwice: [3, 3], stopEarly: { again: 3, header: true } },
    });
  });

  it("refuses a change that names an unknown input", () => {
    assertThrows(
      () =>
        applyExpectedLifecycleChanges(recorded(), [
          { reason: "test", inputs: ["z"], lifecycle: {} },
        ]),
      Error,
      "unknown input: z",
    );
  });

  it("refuses a change that does not change anything", () => {
    assertThrows(
      () =>
        applyExpectedLifecycleChanges(recorded(), [
          {
            reason: "test",
            inputs: ["x"],
            lifecycle: { readTwice: [3, 0] },
          },
        ]),
      Error,
      "does not change",
    );
  });

  it("refuses a change that only restates fields in another key order", () => {
    assertThrows(
      () =>
        applyExpectedLifecycleChanges(recorded(), [
          {
            reason: "test",
            inputs: ["x"],
            lifecycle: {
              readTwice: [3, 0],
              stopEarly: { header: true, again: 0 },
            },
          },
        ]),
      Error,
      "does not change",
    );
  });
});
