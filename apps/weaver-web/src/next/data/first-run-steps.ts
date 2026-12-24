// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

export type FirstRunStep =
  | "interests"
  | "import"
  | "network"
  | "networkConnection"
  | "networkRoutes"
  | "provider"
  | "trackers"
  | "trackerSetup"
  | "folders"
  | "torrentImport"
  | "performance"
  | "scripts"
  | "done";

/** What the operator means to download with; the other steps follow it. */
export interface Interests {
  usenet: boolean;
  torrents: boolean;
}

/** What was answered at a gate: whether the steps behind it are walked now. */
export type GateChoice = "undecided" | "now" | "later";

/** Everything that decides which steps the walk has. */
export interface FirstRunPlan extends Interests {
  /**
   * Whether the machine has a performance profile to choose: a board that can
   * honour a single one is asked nothing.
   */
  offersProfile: boolean;
  networking: GateChoice;
  trackers: GateChoice;
}

function shows(step: FirstRunStep, plan: FirstRunPlan): boolean {
  switch (step) {
    case "interests":
    case "import":
    case "network":
    case "folders":
    case "scripts":
    case "done":
      return true;
    case "networkConnection":
    case "networkRoutes":
      return plan.networking === "now";
    case "provider":
      return plan.usenet;
    case "trackers":
    case "torrentImport":
      return plan.torrents;
    case "trackerSetup":
      return plan.torrents && plan.trackers === "now";
    case "performance":
      return plan.offersProfile;
  }
}

const ORDER: readonly FirstRunStep[] = [
  "interests",
  "import",
  "network",
  "networkConnection",
  "networkRoutes",
  "provider",
  "trackers",
  "trackerSetup",
  "folders",
  "torrentImport",
  "performance",
  "scripts",
  "done",
];

/** The walk's steps, in order. */
export function stepsFor(plan: FirstRunPlan): readonly FirstRunStep[] {
  return ORDER.filter((step) => shows(step, plan));
}

/** The step `by` places along from `step`, or `step` itself past either end. */
export function stepFrom(
  steps: readonly FirstRunStep[],
  step: FirstRunStep,
  by: -1 | 1,
): FirstRunStep {
  return steps[steps.indexOf(step) + by] ?? step;
}
