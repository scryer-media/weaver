// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { formatRate } from "../../data/format.ts";

/** The rules as the screens show them. Times are epoch milliseconds. */

export type RuleMode = "DISABLED" | "DRY_RUN" | "ENABLED";
export type DryRunReason = "EDITED" | "MASS_MATCH" | "RESTORED";
export type CandidateState = "MATCHED" | "WAITING" | "ACTED";
export type ActionKind =
  | "ADD_TAG"
  | "REMOVE_TAG"
  | "SET_UPLOAD_LIMIT"
  | "SET_DOWNLOAD_LIMIT"
  | "PAUSE"
  | "RESUME"
  | "STOP_SEEDING"
  | "RUN_SCRIPT";
export type ActionResult =
  | "APPLIED"
  | "NO_MATCH_AT_EXECUTION"
  | "UNKNOWN_AT_EXECUTION"
  | "NOT_APPLICABLE"
  | "JOB_GONE"
  | "FAILED";

export type RuleSummary = {
  id: number;
  name: string;
  mode: RuleMode;
  dryRunReason: DryRunReason | null;
  matchCount: number;
  lastActionAt: number | null;
  /** How often it waited for facts, and how often it failed: outcomes, not jobs. */
  heldCount: number;
  failingCount: number;
};

/** A job's id is text: it can be larger than a JavaScript number holds exactly. */
export type RuleCandidate = {
  jobId: string;
  jobName: string | null;
  state: CandidateState;
  firstMatchAt: number;
  dueAt: number | null;
};

export type RuleAction = {
  id: string;
  at: number;
  ruleId: number;
  ruleName: string;
  jobId: string;
  jobName: string | null;
  kind: ActionKind;
  /** For RUN_SCRIPT, the id of the script job. */
  value: string | null;
  result: ActionResult;
};

export type EnableCounts = {
  matches: number;
  /** Null when the server gave none. */
  privateTorrents: number | null;
  shortOfGoal: number | null;
};

export type TryOutcome =
  | { kind: "NO_MATCH" }
  | { kind: "DECIDED"; outputs: { head: string; values: string[] }[] }
  | { kind: "HELD"; facts: { name: string; reason: string }[] }
  | {
      kind: "FAILED";
      code: "TIME_LIMIT" | "RUNTIME" | "OUTPUT" | "INPUT_TOO_LARGE";
    };

/**
 * What an action was done with: a phrase to translate, text as it is, or the
 * id of a script job.
 */
export type ActionValueLabel =
  { key: string } | { text: string } | { scriptJob: string };

function limitLabel(value: string): ActionValueLabel {
  const bytesPerSecond = Number(value);
  return bytesPerSecond === 0
    ? { key: "next.rules.action.noLimit" }
    : { text: formatRate(bytesPerSecond) };
}

/** What to show after an action's name; null for one that takes no value. */
export function actionValueLabel(
  action: Pick<RuleAction, "kind" | "value">,
): ActionValueLabel | null {
  const { kind, value } = action;
  switch (kind) {
    case "SET_UPLOAD_LIMIT":
    case "SET_DOWNLOAD_LIMIT":
      return value === null ? null : limitLabel(value);
    case "ADD_TAG":
    case "REMOVE_TAG":
      return value === null ? null : { text: value };
    case "RUN_SCRIPT":
      return value === null ? null : { scriptJob: value };
    case "PAUSE":
    case "RESUME":
    case "STOP_SEEDING":
      return null;
    default: {
      const unhandled: never = kind;
      return unhandled;
    }
  }
}

/**
 * The rule ids with one moved to another place. The same array comes back when
 * nothing moves: the rule is there already, or either place does not exist.
 */
export function movedOrder(
  rules: readonly number[],
  id: number,
  toIndex: number,
): readonly number[] {
  const from = rules.indexOf(id);
  if (from === -1 || from === toIndex || !(toIndex in rules)) {
    return rules;
  }
  const others = rules.filter((entry) => entry !== id);
  return [...others.slice(0, toIndex), id, ...others.slice(toIndex)];
}
