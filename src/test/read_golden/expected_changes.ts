import { equal } from "@std/assert";
import type { GoldenResults, Lifecycle, Outcome } from "./read_golden.ts";

/**
 * A change a new read path is expected to make to the recorded results: the
 * outcome fields it replaces or removes for one case, on some or all inputs.
 */
export interface ExpectedChange {
  /** Why the result changes, citing the PR that changes it. */
  reason: string;
  case: string;
  /** Inputs the change applies to; all of them when omitted. */
  inputs?: string[];
  /** Outcome fields that replace the recorded ones. */
  outcome?: Partial<Outcome>;
  /** Optional outcome fields that are no longer reported (e.g. `error`). */
  remove?: ("header" | "error")[];
}

/** A change a new read path is expected to make to an input's lifecycle. */
export interface ExpectedLifecycleChange {
  /** Why the result changes, citing the PR that changes it. */
  reason: string;
  /** Inputs the change applies to; all of them when omitted. */
  inputs?: string[];
  /** Lifecycle fields that replace the recorded ones. */
  lifecycle: Partial<Lifecycle>;
}

/**
 * Returns `results` with each change applied. Throws when a change names a
 * case or input that is not in the results, or when it does not change any
 * outcome, so a stale entry fails loudly.
 */
export function applyExpectedChanges(
  results: GoldenResults,
  changes: readonly ExpectedChange[],
): GoldenResults {
  const updated: GoldenResults = structuredClone(results);
  changes.forEach((change) => {
    const outcomes = updated[change.case];
    if (outcomes === undefined) {
      throw new Error(`Expected change names an unknown case: ${change.case}`);
    }
    const inputs = change.inputs ?? Object.keys(outcomes);
    const changed = inputs.map((input) =>
      changeOutcome(outcomes, input, change)
    );
    if (!changed.includes(true)) {
      throw new Error(
        `Expected change does not change any outcome for case: ${change.case}`,
      );
    }
  });
  return updated;
}

/** Applies `change` to one input's outcome, returning whether it differs. */
function changeOutcome(
  outcomes: Record<string, Outcome>,
  input: string,
  change: ExpectedChange,
): boolean {
  const original = outcomes[input];
  if (original === undefined) {
    throw new Error(
      `Expected change names an unknown input: ${change.case}/${input}`,
    );
  }
  const outcome: Outcome = { ...original, ...change.outcome };
  for (const field of change.remove ?? []) {
    delete outcome[field];
  }
  outcomes[input] = outcome;
  return !equal(outcome, original);
}

/**
 * Returns `lifecycles` with each change applied. Throws when a change names an
 * input that is not recorded, or when it does not change any lifecycle, so a
 * stale entry fails loudly.
 */
export function applyExpectedLifecycleChanges(
  lifecycles: Record<string, Lifecycle>,
  changes: readonly ExpectedLifecycleChange[],
): Record<string, Lifecycle> {
  const updated = structuredClone(lifecycles);
  changes.forEach((change) => {
    const inputs = change.inputs ?? Object.keys(updated);
    const changed = inputs.map((input) =>
      changeLifecycle(updated, input, change)
    );
    if (!changed.includes(true)) {
      throw new Error(
        "Expected lifecycle change does not change any lifecycle",
      );
    }
  });
  return updated;
}

/** Applies `change` to one input's lifecycle, returning whether it differs. */
function changeLifecycle(
  lifecycles: Record<string, Lifecycle>,
  input: string,
  change: ExpectedLifecycleChange,
): boolean {
  const original = lifecycles[input];
  if (original === undefined) {
    throw new Error(
      `Expected lifecycle change names an unknown input: ${input}`,
    );
  }
  const lifecycle = { ...original, ...change.lifecycle };
  lifecycles[input] = lifecycle;
  return !equal(lifecycle, original);
}
