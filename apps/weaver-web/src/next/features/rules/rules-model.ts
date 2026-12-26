// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { formatRate } from "../../data/format.ts";
import type {
  RuleFactName,
  RuleOutputName,
  UnknownName,
} from "./builder-model.ts";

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
  | "RUN_SCRIPT"
  | "SEARCH_CROSS_SEEDS";
export type ActionResult =
  | "APPLIED"
  | "NO_MATCH_AT_EXECUTION"
  | "UNKNOWN_AT_EXECUTION"
  | "NOT_APPLICABLE"
  | "JOB_GONE"
  | "FAILED";

export type HealthState = "HEALTHY" | "REFUSED" | "FAILING";
export type UnknownReason = "NO_TRACKER_ANSWER" | "NOT_READ";
export type FailureKind =
  "TIME_LIMIT" | "RUNTIME" | "OUTPUT" | "INPUT_TOO_LARGE";
export type OutputProblem =
  | "WRONG_KIND"
  | "NEGATIVE"
  | "NOT_WHOLE"
  | "TOO_LARGE"
  | "TOO_LONG"
  | "TOO_MANY"
  | "REFUSED";
export type DiagnosticCode =
  | "SYNTAX"
  | "TOO_LARGE"
  | "INPUT_IMPORT"
  | "WHOLE_INPUT"
  | "WHOLE_SUBJECT"
  | "WHOLE_FACTS"
  | "DYNAMIC_FIELD"
  | "DYNAMIC_FACT"
  | "UNKNOWN_SECTION"
  | "UNKNOWN_FIELD"
  | "UNKNOWN_FACT"
  | "OUTSIDE_DATA"
  | "TOO_DEEP"
  | "DYNAMIC_PATTERN"
  | "UNSUPPORTED_BUILTIN"
  | "DUPLICATE_RULE";
/** Why a stored rule has no form. */
export type FormMissing =
  | "WRITTEN_AS_TEXT"
  | "UNKNOWN_VERSION"
  | "TRUNCATED"
  | "TOO_LARGE"
  | "UNKNOWN_CODE"
  | "NOT_TEXT"
  | "TRAILING";

/** Something wrong with a rule's text. Line and column are 1-based characters. */
export type RegoDiagnostic = {
  code: DiagnosticCode;
  line: number | null;
  column: number | null;
  text: string;
};

/** Why a rule could not be judged. */
export type JudgeFailure = {
  kind: FailureKind;
  /** OUTPUT: the head, and what is wrong with what it was given. */
  output: RuleOutputName | UnknownName | null;
  outputProblem: OutputProblem | null;
  /** INPUT_TOO_LARGE: how large it was, and how large it may be. */
  sizeBytes: number | null;
  limitBytes: number | null;
};

export type RuleSummary = {
  id: number;
  name: string;
  mode: RuleMode;
  dryRunReason: DryRunReason | null;
  matchCount: number;
  lastActionAt: number | null;
  health: HealthState;
  /** How often it waited for facts, and how often it failed: outcomes, not jobs. */
  heldCount: number;
  failingCount: number;
};

/** A rule as its own page shows it, without its text. */
export type RuleStanding = RuleSummary & {
  revision: number;
  maxActionsPerRun: number;
  graceSeconds: number;
  diagnostics: readonly RegoDiagnostic[];
  failure: JudgeFailure | null;
  held: readonly { reason: UnknownReason; count: number }[];
};

/** A job's id is text: it can be larger than a JavaScript number holds exactly. */
export type RuleCandidate = {
  jobId: string;
  jobName: string | null;
  state: CandidateState;
  firstMatchAt: number | null;
  dueAt: number | null;
};

export type RuleAction = {
  id: string;
  at: number | null;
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
  | { kind: "DECIDED"; actions: Pick<RuleAction, "kind" | "value">[] }
  | {
      kind: "HELD";
      facts: { name: RuleFactName | UnknownName; reason: UnknownReason }[];
    }
  | { kind: "FAILED"; failure: JudgeFailure }
  | { kind: "NO_SUCH_JOB" }
  | { kind: "REFUSED" };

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
    case "SEARCH_CROSS_SEEDS":
      return null;
    default: {
      const unhandled: never = kind;
      return unhandled;
    }
  }
}
