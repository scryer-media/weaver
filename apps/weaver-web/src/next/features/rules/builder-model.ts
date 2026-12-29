// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The rule builder's form as plain data, and the changes made to it.
 *
 * The server's schema says what a condition may read and what an output may
 * set. Numbers stay the text that was typed: a byte count can be larger than
 * a JavaScript number holds exactly. Every change returns a new model.
 */

export type ScalarKind =
  "BOOL" | "INT" | "UINT" | "FLOAT" | "TEXT" | "TEXT_LIST";
declare const unknownName: unique symbol;
/**
 * A name the server gave that this page does not know, kept as it came: the
 * server is newer than the page.
 */
export type UnknownName = string & { readonly [unknownName]: true };
/** What a condition may read of any download, always known. */
export type RuleFieldName =
  | "KIND"
  | "NAME"
  | "CATEGORY"
  | "TAGS"
  | "STATE"
  | "PRIVATE"
  | "SIZE_BYTES"
  | "PROGRESS_PERCENT"
  | "AGE_HOURS";
/** What a condition may read of a download that may be unknown. */
export type RuleFactName =
  | "RATIO"
  | "UPLOADED_BYTES"
  | "DOWNLOADED_BYTES"
  | "RUN_UPLOADED_BYTES"
  | "RUN_DOWNLOADED_BYTES"
  | "WASTED_BYTES"
  | "HAVE_BYTES"
  | "WANTED_BYTES"
  | "REMAINING_BYTES"
  | "UPLOAD_BPS"
  | "DOWNLOAD_BPS"
  | "UPLOAD_AVG_BPS"
  | "DOWNLOAD_AVG_BPS"
  | "ETA_SECONDS"
  | "UPLOAD_LIMIT"
  | "DOWNLOAD_LIMIT"
  | "PEERS"
  | "PEERS_SEEDING"
  | "PEERS_LEECHING"
  | "MAX_PEERS"
  | "SWARM_SEEDS"
  | "SWARM_LEECHERS"
  | "ACTIVE_HOURS"
  | "SEEDING_HOURS"
  | "CONSECUTIVE_SEEDING_HOURS"
  | "IDLE_HOURS"
  | "COMPLETED_HOURS"
  | "LAST_SEEN_COMPLETE_HOURS"
  | "SEEDING_GOAL_MET"
  | "FORCED"
  | "CROSS_SEED"
  | "SOURCE"
  | "VERSION"
  | "INFOHASH"
  | "ORIGINAL_NAME"
  | "COMMENT"
  | "CREATED_BY"
  | "TRACKER_HOSTS"
  | "TRACKER_STATUSES"
  | "TRACKER_RULE"
  | "QUEUE_POSITION"
  | "PAUSED_BY"
  | "STORAGE_DIR"
  | "DISK_FREE_BYTES"
  | "HEALTH"
  | "FAILED_BYTES"
  | "TOTAL_FILES"
  | "COMPLETED_FILES"
  | "REMAINING_PAR_FILES"
  | "HAS_PASSWORD"
  | "TOTAL_ARTICLES"
  | "POSTED_ARTICLES"
  | "ACCEPTED_ARTICLES"
  | "FAILED_TRIES"
  | "REPOSTS"
  | "PROFILE"
  | "ERROR_CODE"
  | "CROSS_SEED_SOURCE"
  | "CROSS_SEED_ORIGIN"
  | "CROSS_SEED_PARTIAL";
/** What a condition reads. The two sections have names of their own. */
export type RuleEntry =
  | { section: "SUBJECT"; name: RuleFieldName | UnknownName }
  | { section: "FACTS"; name: RuleFactName | UnknownName };
export type RuleSection = RuleEntry["section"];
/** The rules offered to start from. */
export type RuleTemplateId =
  | "TAG_PRIVATE"
  | "LIMIT_UPLOAD_AFTER_RATIO"
  | "STOP_IDLE_SEEDS"
  | "PAUSE_STALLED"
  | "TAG_FAILED_UPLOADS";
export type Comparison =
  | "IS_TRUE"
  | "IS_FALSE"
  | "EQUALS"
  | "NOT_EQUALS"
  | "GREATER_THAN"
  | "GREATER_OR_EQUAL"
  | "LESS_THAN"
  | "LESS_OR_EQUAL"
  | "IS_ONE_OF"
  | "IS_NOT_ONE_OF"
  | "CONTAINS"
  | "NOT_CONTAINS"
  | "CONTAINS_ANY"
  | "CONTAINS_NONE"
  | "IS_EMPTY"
  | "IS_NOT_EMPTY"
  | "HAS_VALUE"
  | "HAS_NO_VALUE";
export type OperandKind = "NONE" | "NUMBER" | "TEXT" | "TEXT_SET";
/** The outputs a rule may set. */
export type RuleOutputName =
  | "ADD_TAGS"
  | "REMOVE_TAGS"
  | "SET_UPLOAD_LIMIT"
  | "SET_DOWNLOAD_LIMIT"
  | "PAUSE"
  | "RESUME"
  | "STOP_SEEDING"
  | "RUN_SCRIPT"
  | "SEARCH_CROSS_SEEDS";
export type HeadKind = "FLAG" | "UINT" | "TEXT" | "TEXT_LIST";
export type RuleJoin = "ALL" | "ANY";

export type BuilderField = {
  entry: RuleEntry;
  kind: ScalarKind;
  comparisons: readonly { comparison: Comparison; operand: OperandKind }[];
  /** When not empty, the texts of an operand are picked from these. */
  choices: readonly string[];
};
export type BuilderHead = {
  name: RuleOutputName | UnknownName;
  kind: HeadKind;
  /** UINT: the largest value, as a decimal string. */
  max: string | null;
  /** TEXT and TEXT_LIST: bytes of UTF-8 per text. */
  maxLength: number | null;
  /** TEXT_LIST: the most items. */
  maxItems: number | null;
  destructive: boolean;
};
export type BuilderSchema = {
  fields: readonly BuilderField[];
  heads: readonly BuilderHead[];
  maxConditions: number;
  /** The most items in a TEXT_SET operand. */
  maxSetItems: number;
  /** Bytes of UTF-8 in one operand text. */
  maxOperandLength: number;
};

export type BuilderCondition = {
  /** Null while none is picked. */
  entry: RuleEntry | null;
  comparison: Comparison | "";
  /** NUMBER and TEXT operands, as typed. */
  value: string;
  /** TEXT_SET operand. */
  values: string[];
};
export type BuilderOutput = {
  /** Empty while the row is unfinished. */
  head: RuleOutputName | UnknownName | "";
  /** UINT and TEXT heads, as typed. */
  value: string;
  /** TEXT_LIST head. */
  values: string[];
};
export type BuilderModel = {
  join: RuleJoin;
  conditions: BuilderCondition[];
  outputs: BuilderOutput[];
};

/** A script job a rule can run. Two can have the same name. */
export type ScriptJob = { id: string; name: string; enabled: boolean };

export type RowProblem = { row: number; code: BuilderProblemCode };
export type BuilderProblemCode =
  | "UNFINISHED"
  | "NOT_A_NUMBER"
  | "NOT_WHOLE"
  | "NEGATIVE"
  | "TOO_LARGE"
  | "TOO_LONG"
  | "TOO_MANY"
  | "EMPTY"
  | "NOT_A_CHOICE"
  | "UNREPRESENTABLE"
  | "DUPLICATE";

/** The most digits a FLOAT operand takes after its point. */
const MAX_FRACTION_DIGITS = 6;

function unreachable(value: never): never {
  throw new Error(`Unhandled member: ${String(value)}`);
}

function emptyCondition(): BuilderCondition {
  return { entry: null, comparison: "", value: "", values: [] };
}

function emptyOutput(): BuilderOutput {
  return { head: "", value: "", values: [] };
}

export function emptyModel(): BuilderModel {
  return {
    join: "ALL",
    conditions: [emptyCondition()],
    outputs: [emptyOutput()],
  };
}

/* ------------------------------------------------------------------ lookups */

/** Tells an entry from every other: one name could stand in both sections. */
export function entryKey({ section, name }: RuleEntry): string {
  return `${section}.${name}`;
}

/** The field a condition reads, or null while it names none the schema lists. */
export function fieldOf(
  schema: BuilderSchema,
  condition: Pick<BuilderCondition, "entry">,
): BuilderField | null {
  if (condition.entry === null) {
    return null;
  }
  const key = entryKey(condition.entry);
  return schema.fields.find((field) => entryKey(field.entry) === key) ?? null;
}

/** The head an output sets, or null while it names none the schema lists. */
export function headOf(
  schema: BuilderSchema,
  output: Pick<BuilderOutput, "head">,
): BuilderHead | null {
  return schema.heads.find((head) => head.name === output.head) ?? null;
}

/** What a field's comparison takes, or null when the field does not offer it. */
function operandIn(
  field: BuilderField | null,
  comparison: Comparison | "",
): OperandKind | null {
  return (
    field?.comparisons.find((entry) => entry.comparison === comparison)
      ?.operand ?? null
  );
}

/** What a condition's comparison takes, or null while the row is unfinished. */
export function operandOf(
  schema: BuilderSchema,
  condition: BuilderCondition,
): OperandKind | null {
  return operandIn(fieldOf(schema, condition), condition.comparison);
}

/* --------------------------------------------------------------- conditions */

/** `rows` with one row changed, or the same array when there is no such row. */
function changeRow<T>(rows: T[], row: number, change: (entry: T) => T): T[] {
  return row in rows
    ? rows.map((entry, at) => (at === row ? change(entry) : entry))
    : rows;
}

function changeCondition(
  model: BuilderModel,
  row: number,
  change: (condition: BuilderCondition) => BuilderCondition,
): BuilderModel {
  return { ...model, conditions: changeRow(model.conditions, row, change) };
}

/**
 * Reads another field. The rest of the row stays only when the new field is
 * of the same kind and offers the comparison with the same operand.
 */
export function setConditionField(
  model: BuilderModel,
  row: number,
  entry: RuleEntry,
  schema: BuilderSchema,
): BuilderModel {
  return changeCondition(model, row, (condition) => {
    const before = fieldOf(schema, condition);
    const after = fieldOf(schema, { entry });
    const operand = operandIn(after, condition.comparison);
    const kept =
      before !== null &&
      after !== null &&
      before.kind === after.kind &&
      operand !== null &&
      operand === operandIn(before, condition.comparison);
    return kept ? { ...condition, entry } : { ...emptyCondition(), entry };
  });
}

/** Compares another way. The operand is cleared when the new one is of another kind. */
export function setConditionComparison(
  model: BuilderModel,
  row: number,
  comparison: Comparison,
  schema: BuilderSchema,
): BuilderModel {
  return changeCondition(model, row, (condition) => {
    const field = fieldOf(schema, condition);
    return operandIn(field, comparison) ===
      operandIn(field, condition.comparison)
      ? { ...condition, comparison }
      : { ...condition, comparison, value: "", values: [] };
  });
}

export function setConditionValue(
  model: BuilderModel,
  row: number,
  value: string,
): BuilderModel {
  return changeCondition(model, row, (condition) => ({ ...condition, value }));
}

export function setConditionValues(
  model: BuilderModel,
  row: number,
  values: readonly string[],
): BuilderModel {
  return changeCondition(model, row, (condition) => ({
    ...condition,
    values: [...values],
  }));
}

/** Adds an unfinished condition; the same model once there are as many as the schema takes. */
export function addCondition(
  model: BuilderModel,
  schema: BuilderSchema,
): BuilderModel {
  return model.conditions.length >= schema.maxConditions
    ? model
    : { ...model, conditions: [...model.conditions, emptyCondition()] };
}

/** `rows` without one row; the only row there is gives way to an empty one. */
function withoutRow<T>(rows: T[], row: number, empty: () => T): T[] {
  if (!(row in rows)) {
    return rows;
  }
  return rows.length === 1 ? [empty()] : rows.filter((_, at) => at !== row);
}

export function removeCondition(
  model: BuilderModel,
  row: number,
): BuilderModel {
  return {
    ...model,
    conditions: withoutRow(model.conditions, row, emptyCondition),
  };
}

export function setJoin(model: BuilderModel, join: RuleJoin): BuilderModel {
  return { ...model, join };
}

/* ------------------------------------------------------------------ outputs */

/** What the server has that some heads are there for. */
export interface HeadsFor {
  /** The server offers scripts. */
  scripts: boolean;
  /** The server's build can search for cross-seeds. */
  crossSeedSearch: boolean;
}

/** Whether the server has what the head is there for. */
const headOffered = (name: BuilderHead["name"], server: HeadsFor): boolean =>
  (server.scripts || name !== "RUN_SCRIPT") &&
  (server.crossSeedSearch || name !== "SEARCH_CROSS_SEEDS");

/**
 * The heads a row may set: those no other row has, in the schema's order.
 * One the server has no use for is kept only by a row that has it.
 */
export function availableHeads(
  model: BuilderModel,
  schema: BuilderSchema,
  row: number,
  server: HeadsFor,
): BuilderHead[] {
  const taken = new Set(
    model.outputs.filter((_, at) => at !== row).map((output) => output.head),
  );
  return schema.heads.filter(
    ({ name }) =>
      !taken.has(name) &&
      (headOffered(name, server) || model.outputs[row]?.head === name),
  );
}

/** Whether some row sets every head that is offered. */
export function everyHeadChosen(
  model: BuilderModel,
  schema: BuilderSchema,
  server: HeadsFor,
): boolean {
  const chosen = new Set(model.outputs.map((output) => output.head));
  return schema.heads.every(
    ({ name }) => chosen.has(name) || !headOffered(name, server),
  );
}

function changeOutput(
  model: BuilderModel,
  row: number,
  change: (output: BuilderOutput) => BuilderOutput,
): BuilderModel {
  return { ...model, outputs: changeRow(model.outputs, row, change) };
}

/**
 * Sets another head. The value is cleared when the new head is of another
 * kind. A head another row has is refused: the same model comes back.
 */
export function setOutputHead(
  model: BuilderModel,
  row: number,
  head: RuleOutputName | UnknownName,
  schema: BuilderSchema,
): BuilderModel {
  if (model.outputs.some((output, at) => at !== row && output.head === head)) {
    return model;
  }
  return changeOutput(model, row, (output) => {
    const before = headOf(schema, output);
    const after = headOf(schema, { head });
    return before !== null && before.kind === after?.kind
      ? { ...output, head }
      : { ...emptyOutput(), head };
  });
}

export function setOutputValue(
  model: BuilderModel,
  row: number,
  value: string,
): BuilderModel {
  return changeOutput(model, row, (output) => ({ ...output, value }));
}

export function setOutputValues(
  model: BuilderModel,
  row: number,
  values: readonly string[],
): BuilderModel {
  return changeOutput(model, row, (output) => ({
    ...output,
    values: [...values],
  }));
}

/** Adds an unfinished output; the same model once every head is chosen. */
export function addOutput(
  model: BuilderModel,
  schema: BuilderSchema,
  server: HeadsFor,
): BuilderModel {
  return everyHeadChosen(model, schema, server)
    ? model
    : { ...model, outputs: [...model.outputs, emptyOutput()] };
}

export function removeOutput(model: BuilderModel, row: number): BuilderModel {
  return { ...model, outputs: withoutRow(model.outputs, row, emptyOutput) };
}

/* ----------------------------------------------------------------- problems */

/** A decimal without a zero ahead of its other digits. */
const DECIMAL = /^(-?)(0|[1-9]\d*)(?:\.(\d+))?$/;

/** Control characters, the two line separators and half of a surrogate pair. */
const UNREPRESENTABLE = /[\p{Cc}\p{Cs}\u2028\u2029]/u;

const encoder = new TextEncoder();

function byteLength(text: string): number {
  return encoder.encode(text).length;
}

/** Whether one whole decimal is larger than another, whatever their size. */
function exceeds(digits: string, max: string): boolean {
  return digits.length === max.length
    ? digits > max
    : digits.length > max.length;
}

type NumberRule = {
  whole: boolean;
  signed: boolean;
  max: string | null;
  /** The largest value under zero, without its sign, where it is not `max`. */
  maxNegative?: string;
};

/** A number is compared in 64 bits. */
const MAX_UINT = "18446744073709551615";
const MAX_INT = "9223372036854775807";
const MAX_NEGATIVE_INT = "9223372036854775808";

function numberProblem(
  value: string,
  rule: NumberRule,
): BuilderProblemCode | null {
  // Nothing typed is a missing value rather than a malformed one.
  if (value === "") {
    return "EMPTY";
  }
  const parts = DECIMAL.exec(value);
  if (parts === null) {
    return "NOT_A_NUMBER";
  }
  const [, sign, whole = "", fraction] = parts;
  if (rule.whole && fraction !== undefined) {
    return "NOT_WHOLE";
  }
  if (!rule.signed && sign === "-") {
    return "NEGATIVE";
  }
  const max = sign === "-" ? (rule.maxNegative ?? rule.max) : rule.max;
  if (max !== null && exceeds(whole, max)) {
    return "TOO_LARGE";
  }
  if (fraction !== undefined && fraction.length > MAX_FRACTION_DIGITS) {
    return "TOO_LONG";
  }
  return null;
}

function textProblem(
  value: string,
  maxLength: number | null,
  choices: readonly string[],
): BuilderProblemCode | null {
  if (maxLength !== null && byteLength(value) > maxLength) {
    return "TOO_LONG";
  }
  if (value === "") {
    return "EMPTY";
  }
  if (choices.length > 0 && !choices.includes(value)) {
    return "NOT_A_CHOICE";
  }
  return UNREPRESENTABLE.test(value) ? "UNREPRESENTABLE" : null;
}

function textsProblem(
  values: readonly string[],
  maxLength: number | null,
  maxItems: number | null,
  choices: readonly string[],
): BuilderProblemCode | null {
  if (
    maxLength !== null &&
    values.some((value) => byteLength(value) > maxLength)
  ) {
    return "TOO_LONG";
  }
  if (maxItems !== null && values.length > maxItems) {
    return "TOO_MANY";
  }
  if (values.length === 0 || values.includes("")) {
    return "EMPTY";
  }
  if (choices.length > 0 && values.some((value) => !choices.includes(value))) {
    return "NOT_A_CHOICE";
  }
  return values.some((value) => UNREPRESENTABLE.test(value))
    ? "UNREPRESENTABLE"
    : null;
}

/** What a number compared with a field of this kind may be. */
function operandRule(kind: ScalarKind): NumberRule {
  switch (kind) {
    case "FLOAT":
      return { whole: false, signed: true, max: MAX_UINT };
    case "UINT":
      return { whole: true, signed: false, max: MAX_UINT };
    case "INT":
    case "BOOL":
    case "TEXT":
    case "TEXT_LIST":
      return {
        whole: true,
        signed: true,
        max: MAX_INT,
        maxNegative: MAX_NEGATIVE_INT,
      };
    default:
      return unreachable(kind);
  }
}

function conditionProblem(
  condition: BuilderCondition,
  schema: BuilderSchema,
): BuilderProblemCode | null {
  const field = fieldOf(schema, condition);
  const operand = operandIn(field, condition.comparison);
  if (field === null || operand === null) {
    return "UNFINISHED";
  }
  switch (operand) {
    case "NONE":
      return null;
    case "NUMBER":
      return numberProblem(condition.value, operandRule(field.kind));
    case "TEXT":
      return textProblem(
        condition.value,
        schema.maxOperandLength,
        field.choices,
      );
    case "TEXT_SET":
      return textsProblem(
        condition.values,
        schema.maxOperandLength,
        schema.maxSetItems,
        field.choices,
      );
    default:
      return unreachable(operand);
  }
}

function outputProblem(
  output: BuilderOutput,
  schema: BuilderSchema,
): BuilderProblemCode | null {
  const head = headOf(schema, output);
  if (head === null) {
    return "UNFINISHED";
  }
  switch (head.kind) {
    case "FLAG":
      return null;
    case "UINT":
      return numberProblem(output.value, {
        whole: true,
        signed: false,
        max: head.max,
      });
    case "TEXT":
      return textProblem(output.value, head.maxLength, []);
    case "TEXT_LIST":
      return textsProblem(output.values, head.maxLength, head.maxItems, []);
    default:
      return unreachable(head.kind);
  }
}

function rowProblems<T>(
  rows: readonly T[],
  problemOf: (entry: T, row: number) => BuilderProblemCode | null,
): RowProblem[] {
  return rows.flatMap((entry, row) => {
    const code = problemOf(entry, row);
    return code === null ? [] : [{ row, code }];
  });
}

/** What is wrong with the conditions, at most one problem for a row. */
export function conditionProblems(
  model: BuilderModel,
  schema: BuilderSchema,
): RowProblem[] {
  return rowProblems(model.conditions, (condition) =>
    conditionProblem(condition, schema),
  );
}

/** A tag is kept trimmed, and a comma parts one from the next. */
function tagsProblem(values: readonly string[]): BuilderProblemCode | null {
  if (values.some((value) => value.trim() === "")) {
    return "EMPTY";
  }
  return values.some((value) => value.includes(",")) ? "UNREPRESENTABLE" : null;
}

/** What is wrong with a row that is sound on its own, given the other sound ones. */
function togetherProblem(
  row: number,
  sound: ReadonlyMap<
    BuilderOutput["head"],
    { row: number; values: readonly string[] }
  >,
  head: BuilderOutput["head"],
): BuilderProblemCode | null {
  const values = sound.get(head)?.values ?? [];
  switch (head) {
    case "ADD_TAGS":
      return tagsProblem(values);
    case "REMOVE_TAGS": {
      const added = new Set(
        (sound.get("ADD_TAGS")?.values ?? []).map((value) => value.trim()),
      );
      return (
        tagsProblem(values) ??
        (values.some((value) => added.has(value.trim())) ? "DUPLICATE" : null)
      );
    }
    case "PAUSE":
    case "RESUME": {
      const other = sound.get(head === "PAUSE" ? "RESUME" : "PAUSE");
      return other !== undefined && other.row < row ? "DUPLICATE" : null;
    }
    case "":
    case "SET_UPLOAD_LIMIT":
    case "SET_DOWNLOAD_LIMIT":
    case "STOP_SEEDING":
    case "RUN_SCRIPT":
    case "SEARCH_CROSS_SEEDS":
      return null;
    default:
      // Only a name this page does not know is left: the server judges it.
      head satisfies UnknownName;
      return null;
  }
}

/** What is wrong with the outputs, at most one problem for a row. */
export function outputProblems(
  model: BuilderModel,
  schema: BuilderSchema,
): RowProblem[] {
  const own = model.outputs.map((output, row) => {
    const repeated = model.outputs
      .slice(0, row)
      .some((earlier) => earlier.head === output.head);
    return outputProblem(output, schema) ?? (repeated ? "DUPLICATE" : null);
  });
  const sound = new Map(
    model.outputs.flatMap(({ head, values }, row) =>
      own[row] === null ? [[head, { row, values }] as const] : [],
    ),
  );
  return rowProblems(
    model.outputs,
    (output, row) => own[row] ?? togetherProblem(row, sound, output.head),
  );
}

/** The rows that run a script job there is no more. */
export function missingScripts(
  model: BuilderModel,
  scriptJobs: readonly ScriptJob[],
): RowProblem[] {
  return rowProblems(model.outputs, ({ head, value }) =>
    head === "RUN_SCRIPT" &&
    value !== "" &&
    !scriptJobs.some((job) => job.id === value)
      ? "NOT_A_CHOICE"
      : null,
  );
}

/** Whether the form describes a whole rule. */
export function isComplete(
  model: BuilderModel,
  schema: BuilderSchema,
): boolean {
  return (
    model.conditions.length > 0 &&
    model.outputs.length > 0 &&
    conditionProblems(model, schema).length === 0 &&
    outputProblems(model, schema).length === 0
  );
}
