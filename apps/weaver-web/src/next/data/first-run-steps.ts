// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

export type FirstRunStep =
  "import" | "provider" | "folders" | "performance" | "scripts" | "done";

/**
 * The walk's steps, in order.
 *
 * Performance is only one of them on a machine with something to choose: a
 * board that can honour a single profile is asked nothing.
 */
export function stepsFor(offersProfile: boolean): readonly FirstRunStep[] {
  return offersProfile
    ? ["import", "provider", "folders", "performance", "scripts", "done"]
    : ["import", "provider", "folders", "scripts", "done"];
}

/** The step `by` places along from `step`, or `step` itself past either end. */
export function stepFrom(
  steps: readonly FirstRunStep[],
  step: FirstRunStep,
  by: -1 | 1,
): FirstRunStep {
  return steps[steps.indexOf(step) + by] ?? step;
}
