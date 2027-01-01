// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { DraftFate } from "../../lib/form-edits.ts";
import type { FailedRequest } from "../../lib/refusal.ts";
import type {
  BuilderModel,
  BuilderProblemCode,
  BuilderSchema,
  Comparison,
  HeadKind,
  OperandKind,
  RowProblem,
  RuleEntry,
  RuleFactName,
  RuleFieldName,
  RuleJoin,
  RuleOutputName,
  RuleTemplateId,
  ScalarKind,
  ScriptJob,
  UnknownName,
} from "../features/rules/builder-model.ts";
import type {
  ActionKind,
  ActionResult,
  CandidateState,
  DiagnosticCode,
  DryRunReason,
  EnableCounts,
  FailureKind,
  FormMissing,
  HealthState,
  JudgeFailure,
  OutputProblem,
  RegoDiagnostic,
  RuleAction,
  RuleCandidate,
  RuleMode,
  RuleStanding,
  RuleSummary,
  TryOutcome,
  UnknownReason,
} from "../features/rules/rules-model.ts";
import { readScriptKind, type ScriptKind } from "./script-instances.ts";

/** What the rules API answers, read into what the screens show. */

/* -------------------------------------------------------------------- enums */

/** The API gave a value this page does not know: the server is newer than it. */
export class UnknownRuleValue extends Error {
  readonly enumName: string;
  readonly value: string;
  constructor(enumName: string, value: string) {
    super(`${enumName} has no ${value}`);
    this.enumName = enumName;
    this.value = value;
  }
}

/**
 * Reads one of an enum's values. The table of them must have every member of
 * the type it stands for, or it does not compile.
 */
function reader<T extends string>(
  enumName: string,
  members: Readonly<Record<T, true>>,
) {
  const known = (value: string): value is T => Object.hasOwn(members, value);
  return (value: string): T => {
    if (!known(value)) {
      throw new UnknownRuleValue(enumName, value);
    }
    return value;
  };
}

/**
 * Reads what a rule names. A stored rule or a newer server can name something
 * this page does not know: that is kept, to be told as unknown.
 */
function nameReader<T extends string>(
  enumName: string,
  members: Readonly<Record<T, true>>,
) {
  const known = (value: string): value is T => Object.hasOwn(members, value);
  const unknown = (value: string): value is UnknownName =>
    value !== "" && !known(value);
  return (value: string): T | UnknownName => {
    if (known(value) || unknown(value)) {
      return value;
    }
    throw new UnknownRuleValue(enumName, value);
  };
}

export const readMode = reader<RuleMode>("RuleMode", {
  DISABLED: true,
  DRY_RUN: true,
  ENABLED: true,
});
export const readDryRunReason = reader<DryRunReason>("RuleDryRunReason", {
  EDITED: true,
  MASS_MATCH: true,
  RESTORED: true,
});
export const readHealthState = reader<HealthState>("RuleHealthState", {
  HEALTHY: true,
  REFUSED: true,
  FAILING: true,
});
export const readFailureKind = reader<FailureKind>("RuleFailureKind", {
  TIME_LIMIT: true,
  RUNTIME: true,
  OUTPUT: true,
  INPUT_TOO_LARGE: true,
});
export const readOutputProblem = reader<OutputProblem>("RuleOutputProblem", {
  WRONG_KIND: true,
  NEGATIVE: true,
  NOT_WHOLE: true,
  TOO_LARGE: true,
  TOO_LONG: true,
  TOO_MANY: true,
  REFUSED: true,
});
export const readUnknownReason = reader<UnknownReason>("RuleUnknownReason", {
  NO_TRACKER_ANSWER: true,
  NOT_READ: true,
});
export const readFormMissing = reader<FormMissing>("RuleFormMissing", {
  WRITTEN_AS_TEXT: true,
  UNKNOWN_VERSION: true,
  TRUNCATED: true,
  TOO_LARGE: true,
  UNKNOWN_CODE: true,
  NOT_TEXT: true,
  TRAILING: true,
});
export const readFormProblem = reader<BuilderProblemCode>("RuleFormProblem", {
  UNFINISHED: true,
  NOT_A_NUMBER: true,
  NOT_WHOLE: true,
  NEGATIVE: true,
  TOO_LARGE: true,
  TOO_LONG: true,
  TOO_MANY: true,
  EMPTY: true,
  NOT_A_CHOICE: true,
  UNREPRESENTABLE: true,
  DUPLICATE: true,
});
export const readDiagnosticCode = reader<DiagnosticCode>("RuleDiagnosticCode", {
  SYNTAX: true,
  TOO_LARGE: true,
  INPUT_IMPORT: true,
  WHOLE_INPUT: true,
  WHOLE_SUBJECT: true,
  WHOLE_FACTS: true,
  DYNAMIC_FIELD: true,
  DYNAMIC_FACT: true,
  UNKNOWN_SECTION: true,
  UNKNOWN_FIELD: true,
  UNKNOWN_FACT: true,
  OUTSIDE_DATA: true,
  TOO_DEEP: true,
  DYNAMIC_PATTERN: true,
  UNSUPPORTED_BUILTIN: true,
  DUPLICATE_RULE: true,
});
export const readCandidateState = reader<CandidateState>("RuleCandidateState", {
  MATCHED: true,
  WAITING: true,
  ACTED: true,
});
export const readActionKind = reader<ActionKind>("RuleActionKind", {
  ADD_TAG: true,
  REMOVE_TAG: true,
  SET_UPLOAD_LIMIT: true,
  SET_DOWNLOAD_LIMIT: true,
  PAUSE: true,
  RESUME: true,
  STOP_SEEDING: true,
  RUN_SCRIPT: true,
  SEARCH_CROSS_SEEDS: true,
});
export const readActionOutcome = reader<ActionResult>("RuleActionOutcome", {
  APPLIED: true,
  NO_MATCH_AT_EXECUTION: true,
  UNKNOWN_AT_EXECUTION: true,
  NOT_APPLICABLE: true,
  JOB_GONE: true,
  FAILED: true,
});
export const readTryOutcome = reader<TryOutcome["kind"]>("RuleTryOutcome", {
  NO_MATCH: true,
  DECIDED: true,
  HELD: true,
  FAILED: true,
  NO_SUCH_JOB: true,
  REFUSED: true,
});
export const readJoin = reader<RuleJoin>("RuleJoin", { ALL: true, ANY: true });
export const readFieldName = nameReader<RuleFieldName>("RuleFieldName", {
  KIND: true,
  NAME: true,
  CATEGORY: true,
  TAGS: true,
  STATE: true,
  PRIVATE: true,
  SIZE_BYTES: true,
  PROGRESS_PERCENT: true,
  AGE_HOURS: true,
});
export const readFactName = nameReader<RuleFactName>("RuleFactName", {
  RATIO: true,
  UPLOADED_BYTES: true,
  DOWNLOADED_BYTES: true,
  RUN_UPLOADED_BYTES: true,
  RUN_DOWNLOADED_BYTES: true,
  WASTED_BYTES: true,
  HAVE_BYTES: true,
  WANTED_BYTES: true,
  REMAINING_BYTES: true,
  UPLOAD_BPS: true,
  DOWNLOAD_BPS: true,
  UPLOAD_AVG_BPS: true,
  DOWNLOAD_AVG_BPS: true,
  ETA_SECONDS: true,
  UPLOAD_LIMIT: true,
  DOWNLOAD_LIMIT: true,
  PEERS: true,
  PEERS_SEEDING: true,
  PEERS_LEECHING: true,
  MAX_PEERS: true,
  SWARM_SEEDS: true,
  SWARM_LEECHERS: true,
  ACTIVE_HOURS: true,
  SEEDING_HOURS: true,
  CONSECUTIVE_SEEDING_HOURS: true,
  IDLE_HOURS: true,
  COMPLETED_HOURS: true,
  LAST_SEEN_COMPLETE_HOURS: true,
  SEEDING_GOAL_MET: true,
  FORCED: true,
  CROSS_SEED: true,
  SOURCE: true,
  VERSION: true,
  INFOHASH: true,
  ORIGINAL_NAME: true,
  COMMENT: true,
  CREATED_BY: true,
  TRACKER_HOSTS: true,
  TRACKER_STATUSES: true,
  TRACKER_RULE: true,
  QUEUE_POSITION: true,
  PAUSED_BY: true,
  STORAGE_DIR: true,
  DISK_FREE_BYTES: true,
  HEALTH: true,
  FAILED_BYTES: true,
  TOTAL_FILES: true,
  COMPLETED_FILES: true,
  REMAINING_PAR_FILES: true,
  HAS_PASSWORD: true,
  TOTAL_ARTICLES: true,
  POSTED_ARTICLES: true,
  ACCEPTED_ARTICLES: true,
  FAILED_TRIES: true,
  REPOSTS: true,
  PROFILE: true,
  ERROR_CODE: true,
  CROSS_SEED_SOURCE: true,
  CROSS_SEED_ORIGIN: true,
  CROSS_SEED_PARTIAL: true,
});
export const readTemplateId = nameReader<RuleTemplateId>("RuleTemplateId", {
  TAG_PRIVATE: true,
  LIMIT_UPLOAD_AFTER_RATIO: true,
  STOP_IDLE_SEEDS: true,
  PAUSE_STALLED: true,
  TAG_FAILED_UPLOADS: true,
});
export const readComparison = reader<Comparison>("RuleComparison", {
  IS_TRUE: true,
  IS_FALSE: true,
  EQUALS: true,
  NOT_EQUALS: true,
  GREATER_THAN: true,
  GREATER_OR_EQUAL: true,
  LESS_THAN: true,
  LESS_OR_EQUAL: true,
  IS_ONE_OF: true,
  IS_NOT_ONE_OF: true,
  CONTAINS: true,
  NOT_CONTAINS: true,
  CONTAINS_ANY: true,
  CONTAINS_NONE: true,
  IS_EMPTY: true,
  IS_NOT_EMPTY: true,
  HAS_VALUE: true,
  HAS_NO_VALUE: true,
});
export const readOperandKind = reader<OperandKind>("RuleOperandKind", {
  NONE: true,
  NUMBER: true,
  TEXT: true,
  TEXT_SET: true,
});
export const readValueKind = reader<ScalarKind>("RuleValueKind", {
  BOOL: true,
  INT: true,
  UINT: true,
  FLOAT: true,
  TEXT: true,
  TEXT_LIST: true,
});
export const readOutputName = nameReader<RuleOutputName>("RuleOutputName", {
  ADD_TAGS: true,
  REMOVE_TAGS: true,
  SET_UPLOAD_LIMIT: true,
  SET_DOWNLOAD_LIMIT: true,
  PAUSE: true,
  RESUME: true,
  STOP_SEEDING: true,
  RUN_SCRIPT: true,
  SEARCH_CROSS_SEEDS: true,
});
export const readOutputKind = reader<HeadKind>("RuleOutputKind", {
  FLAG: true,
  UINT: true,
  TEXT: true,
  TEXT_LIST: true,
});

/* ------------------------------------------------------------------ answers */

export type ApiRuleRow = {
  id: number;
  name: string;
  mode: string;
  dryRunReason: string | null;
  matches: number;
  lastActionAt: string | null;
  health: { state: string; failures: number };
  held: { count: number }[];
};
export type ApiDiagnostic = {
  code: string;
  line: number | null;
  column: number | null;
  text: string;
};
export type ApiFailure = {
  kind: string;
  output: string | null;
  outputProblem: string | null;
  sizeBytes: number | null;
  limitBytes: number | null;
};
export type ApiRuleStanding = Omit<ApiRuleRow, "health" | "held"> & {
  revision: number;
  maxActionsPerRun: number;
  graceSeconds: number;
  health: {
    state: string;
    failures: number;
    diagnostics: ApiDiagnostic[];
    failure: ApiFailure | null;
  };
  held: { reason: string; count: number }[];
};
/** What a condition reads: exactly one is set. */
export type ApiEntry = { field: string | null; fact: string | null };
export type ApiModel = {
  join: string;
  conditions: (ApiEntry & {
    comparison: string;
    value: string;
    values: string[];
  })[];
  outputs: { name: string; value: string; values: string[] }[];
};
export type ApiForm = { model: ApiModel | null; missing: string | null };
export type ApiRuleDetail = {
  rule: ApiRuleStanding;
  rego: string;
  form: ApiForm;
};
export type ApiRevision = {
  revision: number;
  rego: string;
  createdAt: string | null;
  form: ApiForm;
};
export type ApiRowProblem = { row: number; problem: string };
export type ApiRefusal = {
  diagnostics: ApiDiagnostic[];
  form: {
    conditions: ApiRowProblem[];
    outputs: ApiRowProblem[];
    whole: string | null;
  } | null;
};
export type ApiCheck = {
  passed: boolean;
  rego: string | null;
  refusal: ApiRefusal | null;
};
export type ApiSaveResult = {
  rule: ApiRuleStanding | null;
  refusal: ApiRefusal | null;
};
export type ApiSchema = {
  fields: (ApiEntry & {
    kind: string;
    choices: string[];
    comparisons: { comparison: string; operand: string }[];
  })[];
  outputs: {
    name: string;
    kind: string;
    destructive: boolean;
    max: number | null;
    maxItems: number | null;
    maxBytes: number | null;
  }[];
  maxConditions: number;
  maxSetItems: number;
  maxOperandBytes: number;
  keptRevisions: number;
};
export type ApiRuleForm = {
  ruleSchema: ApiSchema;
  ruleTemplates: { id: string; model: ApiModel }[];
  scriptInstances: {
    id: string;
    name: string;
    enabled: boolean;
    trigger: string;
  }[];
};
export type ApiCandidate = {
  jobId: number;
  state: string;
  firstMatchAt: string | null;
  dueAt: string | null;
};
export type ApiAction = {
  id: number;
  ruleId: number;
  jobId: number;
  kind: string;
  text: string | null;
  bytesPerSecond: number | null;
  result: string;
  at: string | null;
};
export type ApiDecidedAction = Pick<
  ApiAction,
  "kind" | "text" | "bytesPerSecond"
>;
export type ApiTryResult = {
  outcome: string;
  actions: ApiDecidedAction[];
  unknownFacts: { name: string; reason: string }[];
  failure: ApiFailure | null;
  refusal: ApiRefusal | null;
};
export type ApiEnableCounts = {
  revision: number;
  matches: number;
  private: number;
  shortOfGoal: number;
};

/* -------------------------------------------------------------- conversions */

function time(value: string | null): number | null {
  const at = value === null ? NaN : Date.parse(value);
  return Number.isNaN(at) ? null : at;
}

function sum(counts: readonly { count: number }[]): number {
  return counts.reduce((total, { count }) => total + count, 0);
}

export function toSummary(rule: ApiRuleRow): RuleSummary {
  return {
    id: rule.id,
    name: rule.name,
    mode: readMode(rule.mode),
    dryRunReason:
      rule.dryRunReason === null ? null : readDryRunReason(rule.dryRunReason),
    matchCount: rule.matches,
    lastActionAt: time(rule.lastActionAt),
    health: readHealthState(rule.health.state),
    heldCount: sum(rule.held),
    failingCount: rule.health.failures,
  };
}

function toDiagnostics(diagnostics: readonly ApiDiagnostic[]) {
  return diagnostics.map(({ code, line, column, text }): RegoDiagnostic => ({
    code: readDiagnosticCode(code),
    line,
    column,
    text,
  }));
}

export function toFailure(failure: ApiFailure): JudgeFailure {
  return {
    kind: readFailureKind(failure.kind),
    output: failure.output === null ? null : readOutputName(failure.output),
    outputProblem:
      failure.outputProblem === null
        ? null
        : readOutputProblem(failure.outputProblem),
    sizeBytes: failure.sizeBytes,
    limitBytes: failure.limitBytes,
  };
}

export function toStanding(rule: ApiRuleStanding): RuleStanding {
  return {
    ...toSummary(rule),
    revision: rule.revision,
    maxActionsPerRun: rule.maxActionsPerRun,
    graceSeconds: rule.graceSeconds,
    diagnostics: toDiagnostics(rule.health.diagnostics),
    failure:
      rule.health.failure === null ? null : toFailure(rule.health.failure),
    held: rule.held.map(({ reason, count }) => ({
      reason: readUnknownReason(reason),
      count,
    })),
  };
}

function toEntry({ field, fact }: ApiEntry): RuleEntry {
  if (field !== null) {
    return { section: "SUBJECT", name: readFieldName(field) };
  }
  return { section: "FACTS", name: readFactName(fact ?? "") };
}

export function toModel(model: ApiModel): BuilderModel {
  return {
    join: readJoin(model.join),
    conditions: model.conditions.map((condition) => ({
      entry: toEntry(condition),
      comparison: readComparison(condition.comparison),
      value: condition.value,
      values: condition.values,
    })),
    outputs: model.outputs.map(({ name, value, values }) => ({
      head: readOutputName(name),
      value,
      values,
    })),
  };
}

/** A rule's form, or why it has none. */
export type RuleForm = { model: BuilderModel } | { missing: FormMissing };

export function toForm(form: ApiForm): RuleForm {
  return form.model === null
    ? { missing: readFormMissing(form.missing ?? "") }
    : { model: toModel(form.model) };
}

/** A rule's text, and the form it was written with. */
export type RuleText = { rego: string; form: RuleForm };

export type RuleDetail = RuleText & { rule: RuleStanding };

export function toDetail(detail: ApiRuleDetail): RuleDetail {
  return {
    rule: toStanding(detail.rule),
    rego: detail.rego,
    form: toForm(detail.form),
  };
}

export type RuleRevision = RuleText & {
  revision: number;
  createdAt: number | null;
};

export function toRevision(revision: ApiRevision): RuleRevision {
  return {
    revision: revision.revision,
    rego: revision.rego,
    createdAt: time(revision.createdAt),
    form: toForm(revision.form),
  };
}

/** What the server found wrong with a rule it did not take. */
export type RuleRefusal = {
  diagnostics: RegoDiagnostic[];
  conditions: RowProblem[];
  outputs: RowProblem[];
  /** Wrong with the form as a whole. */
  whole: BuilderProblemCode | null;
};

export const NOTHING_REFUSED: RuleRefusal = {
  diagnostics: [],
  conditions: [],
  outputs: [],
  whole: null,
};

function toRows(problems: readonly ApiRowProblem[]): RowProblem[] {
  return problems.map(({ row, problem }) => ({
    row,
    code: readFormProblem(problem),
  }));
}

export function toRefusal({ diagnostics, form }: ApiRefusal): RuleRefusal {
  return {
    diagnostics: toDiagnostics(diagnostics),
    conditions: toRows(form?.conditions ?? []),
    outputs: toRows(form?.outputs ?? []),
    whole: form === null || !form.whole ? null : readFormProblem(form.whole),
  };
}

export type RuleCheck = {
  /** The text the rule stands for; null when the form could not be written. */
  rego: string | null;
  refusal: RuleRefusal | null;
};

export function toCheck({ rego, refusal }: ApiCheck): RuleCheck {
  return { rego, refusal: refusal === null ? null : toRefusal(refusal) };
}

export type RuleSaved = { rule: RuleStanding } | { refusal: RuleRefusal };

export function toSaved({ rule, refusal }: ApiSaveResult): RuleSaved {
  return rule === null
    ? { refusal: refusal === null ? NOTHING_REFUSED : toRefusal(refusal) }
    : { rule: toStanding(rule) };
}

export function toSchema(schema: ApiSchema): BuilderSchema {
  return {
    fields: schema.fields.map((field) => ({
      entry: toEntry(field),
      kind: readValueKind(field.kind),
      choices: field.choices,
      comparisons: field.comparisons.map(({ comparison, operand }) => ({
        comparison: readComparison(comparison),
        operand: readOperandKind(operand),
      })),
    })),
    heads: schema.outputs.map((output) => ({
      name: readOutputName(output.name),
      kind: readOutputKind(output.kind),
      // A large number written out in full, without an exponent.
      max: output.max === null ? null : BigInt(output.max).toString(),
      maxLength: output.maxBytes,
      maxItems: output.maxItems,
      destructive: output.destructive,
    })),
    maxConditions: schema.maxConditions,
    maxSetItems: schema.maxSetItems,
    maxOperandLength: schema.maxOperandBytes,
  };
}

/** What a rule's form is made from. */
export type RuleFormParts = {
  schema: BuilderSchema;
  templates: readonly {
    id: RuleTemplateId | UnknownName;
    model: BuilderModel;
  }[];
  scriptJobs: readonly ScriptJob[];
  /** How many of a rule's texts are kept, the one in force with them. */
  keptRevisions: number;
};

/** The trigger of a script job that rules run. */
const RULE_TRIGGER: ScriptKind = "RULE";

export function toFormParts(form: ApiRuleForm): RuleFormParts {
  return {
    schema: toSchema(form.ruleSchema),
    templates: form.ruleTemplates.map(({ id, model }) => ({
      id: readTemplateId(id),
      model: toModel(model),
    })),
    scriptJobs: form.scriptInstances
      .filter(({ trigger }) => readScriptKind(trigger) === RULE_TRIGGER)
      .map(({ id, name, enabled }) => ({ id, name, enabled })),
    keptRevisions: form.ruleSchema.keptRevisions,
  };
}

/** A candidate before its job is known by name. */
export type CandidateRow = Omit<RuleCandidate, "jobName">;

export function toCandidate(candidate: ApiCandidate): CandidateRow {
  return {
    jobId: String(candidate.jobId),
    state: readCandidateState(candidate.state),
    firstMatchAt: time(candidate.firstMatchAt),
    dueAt: time(candidate.dueAt),
  };
}

function actionValue(action: ApiDecidedAction): string | null {
  return action.bytesPerSecond === null
    ? action.text
    : String(action.bytesPerSecond);
}

/** An action before its rule and its job are known by name. */
export type ActionRow = Omit<RuleAction, "ruleName" | "jobName">;

export function toAction(action: ApiAction): ActionRow {
  return {
    id: String(action.id),
    at: time(action.at),
    ruleId: action.ruleId,
    jobId: String(action.jobId),
    kind: readActionKind(action.kind),
    value: actionValue(action),
    result: readActionOutcome(action.result),
  };
}

export type RuleTried = { outcome: TryOutcome; refusal: RuleRefusal | null };

function outcomeOf(result: ApiTryResult): TryOutcome {
  const kind = readTryOutcome(result.outcome);
  switch (kind) {
    case "NO_MATCH":
    case "NO_SUCH_JOB":
    case "REFUSED":
      return { kind };
    case "DECIDED":
      return {
        kind,
        actions: result.actions.map((action) => ({
          kind: readActionKind(action.kind),
          value: actionValue(action),
        })),
      };
    case "HELD":
      return {
        kind,
        facts: result.unknownFacts.map(({ name, reason }) => ({
          name: readFactName(name),
          reason: readUnknownReason(reason),
        })),
      };
    case "FAILED":
      if (result.failure === null) {
        throw new UnknownRuleValue("RuleFailureKind", "");
      }
      return { kind, failure: toFailure(result.failure) };
    default: {
      const unhandled: never = kind;
      return unhandled;
    }
  }
}

export function toTried(result: ApiTryResult): RuleTried {
  return {
    outcome: outcomeOf(result),
    refusal: result.refusal === null ? null : toRefusal(result.refusal),
  };
}

/** What a rule matches now, and the text it was counted for. */
export type CountedMatches = EnableCounts & { revision: number };

export function toEnableCounts(counts: ApiEnableCounts): CountedMatches {
  return {
    revision: counts.revision,
    matches: counts.matches,
    privateTorrents: counts.private,
    shortOfGoal: counts.shortOfGoal,
  };
}

/* ------------------------------------------------------------------- inputs */

/** What a condition reads, as the API takes it. */
type ReadInput =
  { field: RuleFieldName | UnknownName } | { fact: RuleFactName | UnknownName };

function readInput(entry: RuleEntry): ReadInput {
  switch (entry.section) {
    case "SUBJECT":
      return { field: entry.name };
    case "FACTS":
      return { fact: entry.name };
    default: {
      const unhandled: never = entry;
      return unhandled;
    }
  }
}

export type RuleSourceInput =
  | { rego: string }
  | {
      model: {
        join: RuleJoin;
        conditions: (ReadInput & {
          comparison: Comparison;
          value: string;
          values: string[];
        })[];
        outputs: {
          name: RuleOutputName | UnknownName;
          value: string;
          values: string[];
        }[];
      };
    };

/** The form as the API takes it; null while a condition is unfinished. */
export function modelSource(model: BuilderModel): RuleSourceInput | null {
  const conditions = model.conditions.flatMap(
    ({ entry, comparison, value, values }) =>
      entry === null || comparison === ""
        ? []
        : [{ ...readInput(entry), comparison, value, values }],
  );
  const outputs = model.outputs.flatMap(({ head, value, values }) =>
    head === "" ? [] : [{ name: head, value, values }],
  );
  return conditions.length === model.conditions.length &&
    outputs.length === model.outputs.length
    ? {
        model: {
          join: model.join,
          conditions,
          outputs,
        },
      }
    : null;
}

/* ----------------------------------------------------------------- failures */

export type RuleErrorCode =
  | "RULE_REVISION_MOVED"
  | "RULE_MATCHES_MOVED"
  | "RULE_REFUSED"
  | "RULE_FORM_REFUSED"
  | "RULE_FORM_TOO_LARGE"
  | "RULE_TEXT_TOO_LARGE"
  | "RULE_FIELD_UNKNOWN"
  | "RULE_NAME_TAKEN"
  | "RULE_NAME_INVALID"
  | "RULE_LIMIT_REACHED"
  | "RULE_REVISIONS_EXHAUSTED"
  | "RULE_POSITION_INVALID"
  | "RULES_UNAVAILABLE"
  | "NOT_FOUND"
  | "INVALID_INPUT"
  | "INTERNAL";

const readErrorCode = reader<RuleErrorCode>("error code", {
  RULE_REVISION_MOVED: true,
  RULE_MATCHES_MOVED: true,
  RULE_REFUSED: true,
  RULE_FORM_REFUSED: true,
  RULE_FORM_TOO_LARGE: true,
  RULE_TEXT_TOO_LARGE: true,
  RULE_FIELD_UNKNOWN: true,
  RULE_NAME_TAKEN: true,
  RULE_NAME_INVALID: true,
  RULE_LIMIT_REACHED: true,
  RULE_REVISIONS_EXHAUSTED: true,
  RULE_POSITION_INVALID: true,
  RULES_UNAVAILABLE: true,
  NOT_FOUND: true,
  INVALID_INPUT: true,
  INTERNAL: true,
});

/** Why a request came to nothing. */
export type RequestFailure =
  /** The server refused it, or it did not reach the server: then no code. */
  | { kind: "ERROR"; code: RuleErrorCode | null; error: FailedRequest }
  | { kind: "GONE" }
  /** The answer has a value this page does not know. */
  | { kind: "UNREADABLE" };

export type Answer<T> =
  { ok: true; value: T } | { ok: false; failure: RequestFailure };

export function errorFailure(error: FailedRequest): RequestFailure {
  const code = error.graphQLErrors[0]?.extensions?.code;
  if (typeof code !== "string") {
    return { kind: "ERROR", code: null, error };
  }
  try {
    const known = readErrorCode(code);
    return known === "NOT_FOUND"
      ? { kind: "GONE" }
      : { kind: "ERROR", code: known, error };
  } catch (unknown) {
    if (unknown instanceof UnknownRuleValue) {
      return { kind: "ERROR", code: null, error };
    }
    throw unknown;
  }
}

/** Reads an answer; one with a value this page does not know is unreadable. */
export function readAnswer<T>(read: () => T): Answer<T> {
  try {
    return { ok: true, value: read() };
  } catch (error) {
    if (error instanceof UnknownRuleValue) {
      return { ok: false, failure: { kind: "UNREADABLE" } };
    }
    throw error;
  }
}

/** Whether what the operator confirmed is no longer how the rule stands. */
export function countsMoved(failure: RequestFailure): boolean {
  return (
    failure.kind === "ERROR" &&
    (failure.code === "RULE_MATCHES_MOVED" ||
      failure.code === "RULE_REVISION_MOVED")
  );
}

/* -------------------------------------------------------------------- pages */

export type Page<Row, Cursor> = { rows: Row[]; next: Cursor | null };

/** Rows a list asks for at a time. */
export const PAGE_ROWS = 50;

/** Where a page ended in the rows held: how many are over it, and its cursor. */
type PageEnd<Cursor> = { rows: number; next: Cursor };

/** The rows a list holds, page under page. */
export type Held<Row, Cursor> = Page<Row, Cursor> & {
  /** How many rows were paged to; rows past them may go. */
  wanted: number;
  /** From the top down. */
  ends: readonly PageEnd<Cursor>[];
};

function endOf<Row, Cursor>(
  page: Page<Row, Cursor>,
  over: number,
): PageEnd<Cursor>[] {
  return page.rows.length === 0 || page.next === null
    ? []
    : [{ rows: over + page.rows.length, next: page.next }];
}

/** The first page of a list, as what is held. */
export function heldPage<Row, Cursor>(
  page: Page<Row, Cursor>,
): Held<Row, Cursor> {
  return { ...page, wanted: page.rows.length, ends: endOf(page, 0) };
}

/** The next page under the rows held; one without rows ends the list. */
export function withNextPage<Row, Cursor>(
  held: Held<Row, Cursor>,
  page: Page<Row, Cursor>,
): Held<Row, Cursor> {
  const rows = [...held.rows, ...page.rows];
  return {
    rows,
    next: page.rows.length === 0 ? null : page.next,
    wanted: rows.length,
    ends: [...held.ends, ...endOf(page, held.rows.length)],
  };
}

/**
 * The first page read again over the rows held of a list that only grows at
 * its top. What is held stays when the page reaches it, as far down as was
 * paged to: the rows under the first page end past that go, and are read again
 * from there. Otherwise the page takes the place of what is held.
 */
export function withNewest<Row extends { id: string }, Cursor>(
  held: Held<Row, Cursor>,
  page: Page<Row, Cursor>,
): Held<Row, Cursor> {
  const known = new Set(held.rows.map((row) => row.id));
  const added = page.rows.filter((row) => !known.has(row.id));
  if (added.length === page.rows.length) {
    return heldPage(page);
  }
  if (added.length === 0) {
    return held;
  }
  const rows = [...added, ...held.rows];
  const ends = [
    ...endOf(page, 0),
    ...held.ends
      .map((end) => ({ ...end, rows: end.rows + added.length }))
      .filter((end) => end.rows > page.rows.length),
  ];
  const last = ends.findIndex((end) => end.rows >= held.wanted);
  const end = ends[last];
  return end === undefined || end.rows >= rows.length
    ? { ...held, rows, ends }
    : {
        rows: rows.slice(0, end.rows),
        next: end.next,
        wanted: held.wanted,
        ends: ends.slice(0, last + 1),
      };
}

/** Reads pages from the start until there are as many rows as were held. */
export async function readAgain<Row, Cursor>(
  wanted: number,
  read: (after: Cursor | null) => Promise<Answer<Page<Row, Cursor>>>,
): Promise<Answer<Held<Row, Cursor>>> {
  let held: Held<Row, Cursor> | null = null;
  do {
    const answer: Answer<Page<Row, Cursor>> = await read(held?.next ?? null);
    if (!answer.ok) {
      return answer;
    }
    held =
      held === null ? heldPage(answer.value) : withNextPage(held, answer.value);
  } while (held.next !== null && held.rows.length < wanted);
  return { ok: true, value: held };
}

/* ------------------------------------------------------------------ address */

export type RuleTab = "rule" | "matches" | "actions" | "revisions";

/** What /settings/rules shows, as its query says. */
export type RulesPlace =
  | { kind: "list" }
  | { kind: "actions" }
  /** Null for a rule that starts from nothing. */
  | { kind: "new"; template: RuleTemplateId | UnknownName | null }
  | { kind: "rule"; id: number; tab: RuleTab };

const TABS: Readonly<Record<RuleTab, true>> = {
  rule: true,
  matches: true,
  actions: true,
  revisions: true,
};

function isTab(value: string | null): value is RuleTab {
  return value !== null && Object.hasOwn(TABS, value);
}

export function rulesPlace(query: URLSearchParams): RulesPlace {
  const rule = query.get("rule");
  const view = query.get("view");
  if (rule === null) {
    return view === "actions" ? { kind: "actions" } : { kind: "list" };
  }
  if (rule === "new") {
    const template = query.get("template");
    return {
      kind: "new",
      template:
        template === null || template === "" ? null : readTemplateId(template),
    };
  }
  const id = Number(rule);
  return Number.isSafeInteger(id) && id > 0
    ? { kind: "rule", id, tab: isTab(view) ? view : "rule" }
    : { kind: "list" };
}

export function rulesQuery(place: RulesPlace): Record<string, string> {
  switch (place.kind) {
    case "list":
      return {};
    case "actions":
      return { view: "actions" };
    case "new":
      return { rule: "new", template: place.template ?? "" };
    case "rule":
      return {
        rule: String(place.id),
        ...(place.tab === "rule" ? {} : { view: place.tab }),
      };
    default: {
      const unhandled: never = place;
      return unhandled;
    }
  }
}

/**
 * What is being edited at `from` is kept under another tab of the same rule,
 * and is saved once a new rule becomes a rule.
 */
export function ruleDraftFate(
  from: URLSearchParams,
  to: URLSearchParams,
): DraftFate {
  const held = rulesPlace(from);
  const next = rulesPlace(to);
  if (next.kind !== "rule") return "dropped";
  if (held.kind === "new") return "saved";
  return held.kind === "rule" && held.id === next.id ? "kept" : "dropped";
}
