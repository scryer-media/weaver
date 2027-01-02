// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  countsMoved,
  errorFailure,
  modelSource,
  readActionKind,
  readActionOutcome,
  heldPage,
  readAgain,
  readAnswer,
  readCandidateState,
  readComparison,
  readDiagnosticCode,
  readDryRunReason,
  readFactName,
  readFailureKind,
  readFieldName,
  readFormMissing,
  readFormProblem,
  readHealthState,
  readJoin,
  readMode,
  readOperandKind,
  readOutputKind,
  readOutputName,
  readOutputProblem,
  readTemplateId,
  readTryOutcome,
  readUnknownReason,
  readValueKind,
  rulesPlace,
  rulesQuery,
  toAction,
  toCheck,
  toFormParts,
  toModel,
  toSaved,
  toStanding,
  toSummary,
  toTried,
  UnknownRuleValue,
  withNewest,
  withNextPage,
  type ApiModel,
  type ApiRuleStanding,
  type ApiTryResult,
  type Page,
  type RulesPlace,
} from "../src/next/data/rules.ts";
import {
  outputProblems,
  type BuilderSchema,
} from "../src/next/features/rules/builder-model.ts";
import { createRulesClient } from "../src/next/data/rules-client.ts";
import { refusalKey, refusalMessage } from "../src/lib/refusal.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";

/* -------------------------------------------------------------------- enums */

const ENUMS: [(value: string) => string, string][] = [
  [readMode, "DISABLED DRY_RUN ENABLED"],
  [readDryRunReason, "EDITED MASS_MATCH RESTORED"],
  [readHealthState, "HEALTHY REFUSED FAILING"],
  [readFailureKind, "TIME_LIMIT RUNTIME OUTPUT INPUT_TOO_LARGE"],
  [
    readOutputProblem,
    "WRONG_KIND NEGATIVE NOT_WHOLE TOO_LARGE TOO_LONG TOO_MANY REFUSED",
  ],
  [readUnknownReason, "NO_TRACKER_ANSWER NOT_READ"],
  [
    readFormMissing,
    "WRITTEN_AS_TEXT UNKNOWN_VERSION TRUNCATED TOO_LARGE UNKNOWN_CODE NOT_TEXT TRAILING",
  ],
  [
    readFormProblem,
    "UNFINISHED NOT_A_NUMBER NOT_WHOLE NEGATIVE TOO_LARGE TOO_LONG TOO_MANY EMPTY NOT_A_CHOICE UNREPRESENTABLE DUPLICATE",
  ],
  [
    readDiagnosticCode,
    "SYNTAX TOO_LARGE INPUT_IMPORT WHOLE_INPUT WHOLE_SUBJECT WHOLE_FACTS DYNAMIC_FIELD DYNAMIC_FACT UNKNOWN_SECTION UNKNOWN_FIELD UNKNOWN_FACT OUTSIDE_DATA TOO_DEEP DYNAMIC_PATTERN UNSUPPORTED_BUILTIN DUPLICATE_RULE",
  ],
  [readCandidateState, "MATCHED WAITING ACTED"],
  [
    readActionKind,
    "ADD_TAG REMOVE_TAG SET_UPLOAD_LIMIT SET_DOWNLOAD_LIMIT PAUSE RESUME STOP_SEEDING RUN_SCRIPT SEARCH_CROSS_SEEDS",
  ],
  [
    readActionOutcome,
    "APPLIED NO_MATCH_AT_EXECUTION UNKNOWN_AT_EXECUTION NOT_APPLICABLE JOB_GONE FAILED",
  ],
  [readTryOutcome, "NO_MATCH DECIDED HELD FAILED NO_SUCH_JOB REFUSED"],
  [readJoin, "ALL ANY"],
  [
    readFieldName,
    "KIND NAME CATEGORY TAGS STATE PRIVATE SIZE_BYTES PROGRESS_PERCENT AGE_HOURS",
  ],
  [
    readFactName,
    "RATIO UPLOADED_BYTES DOWNLOADED_BYTES RUN_UPLOADED_BYTES RUN_DOWNLOADED_BYTES WASTED_BYTES HAVE_BYTES WANTED_BYTES REMAINING_BYTES UPLOAD_BPS DOWNLOAD_BPS UPLOAD_AVG_BPS DOWNLOAD_AVG_BPS ETA_SECONDS UPLOAD_LIMIT DOWNLOAD_LIMIT PEERS PEERS_SEEDING PEERS_LEECHING MAX_PEERS SWARM_SEEDS SWARM_LEECHERS ACTIVE_HOURS SEEDING_HOURS CONSECUTIVE_SEEDING_HOURS IDLE_HOURS COMPLETED_HOURS LAST_SEEN_COMPLETE_HOURS SEEDING_GOAL_MET FORCED CROSS_SEED SOURCE VERSION INFOHASH ORIGINAL_NAME COMMENT CREATED_BY TRACKER_HOSTS TRACKER_STATUSES TRACKER_RULE QUEUE_POSITION PAUSED_BY STORAGE_DIR DISK_FREE_BYTES HEALTH FAILED_BYTES TOTAL_FILES COMPLETED_FILES REMAINING_PAR_FILES HAS_PASSWORD TOTAL_ARTICLES POSTED_ARTICLES ACCEPTED_ARTICLES FAILED_TRIES REPOSTS PROFILE ERROR_CODE CROSS_SEED_SOURCE CROSS_SEED_ORIGIN CROSS_SEED_PARTIAL",
  ],
  [
    readTemplateId,
    "TAG_PRIVATE LIMIT_UPLOAD_AFTER_RATIO STOP_IDLE_SEEDS PAUSE_STALLED TAG_FAILED_UPLOADS",
  ],
  [
    readComparison,
    "IS_TRUE IS_FALSE EQUALS NOT_EQUALS GREATER_THAN GREATER_OR_EQUAL LESS_THAN LESS_OR_EQUAL IS_ONE_OF IS_NOT_ONE_OF CONTAINS NOT_CONTAINS CONTAINS_ANY CONTAINS_NONE IS_EMPTY IS_NOT_EMPTY HAS_VALUE HAS_NO_VALUE",
  ],
  [readOperandKind, "NONE NUMBER TEXT TEXT_SET"],
  [readValueKind, "BOOL INT UINT FLOAT TEXT TEXT_LIST"],
  [
    readOutputName,
    "ADD_TAGS REMOVE_TAGS SET_UPLOAD_LIMIT SET_DOWNLOAD_LIMIT PAUSE RESUME STOP_SEEDING RUN_SCRIPT SEARCH_CROSS_SEEDS",
  ],
  [readOutputKind, "FLAG UINT TEXT TEXT_LIST"],
];

/** What a rule can name: the server may know more of these than the page. */
const NAME_READERS = new Set([
  readFieldName,
  readFactName,
  readTemplateId,
  readOutputName,
]);

test("every value of every enum is read; an unknown name is kept, and any other unknown value refused", () => {
  for (const [read, values] of ENUMS) {
    for (const value of values.split(" ")) {
      assert.equal(read(value), value);
    }
    assert.throws(() => read(""), UnknownRuleValue);
    for (const value of ["SOMETHING_NEW", "toString"]) {
      if (NAME_READERS.has(read)) {
        assert.equal(read(value), value);
      } else {
        assert.throws(() => read(value), UnknownRuleValue);
      }
    }
  }
});

test("what the server says of a rule has a sentence here", () => {
  const worded: [string, string][] = [
    ["next.rules.mode", "DISABLED DRY_RUN ENABLED"],
    ["next.rules.dryRunReason", "EDITED MASS_MATCH RESTORED"],
    ["next.rules.health", "HEALTHY REFUSED FAILING"],
    ["next.rules.try.failed", "TIME_LIMIT RUNTIME OUTPUT INPUT_TOO_LARGE"],
    ["next.rules.outputProblem", "WRONG_KIND REFUSED"],
    ["next.rules.reason", "NO_TRACKER_ANSWER NOT_READ"],
    [
      "next.rules.builder.problem",
      "UNFINISHED NOT_A_NUMBER NOT_WHOLE NEGATIVE TOO_LARGE TOO_LONG TOO_MANY EMPTY NOT_A_CHOICE UNREPRESENTABLE DUPLICATE",
    ],
  ];
  for (const [prefix, values] of worded) {
    for (const value of values.split(" ")) {
      assert.ok(nextEn[`${prefix}.${value}`], `${prefix}.${value}`);
    }
  }
});

test("an answer with an unknown value is unreadable, and any other error is not hidden", () => {
  assert.deepEqual(
    readAnswer(() => readMode("PAUSED")),
    { ok: false, failure: { kind: "UNREADABLE" } },
  );
  assert.throws(
    () =>
      readAnswer(() => {
        throw new TypeError("a defect");
      }),
    TypeError,
  );
});

/* ------------------------------------------------------------------ answers */

const standing: ApiRuleStanding = {
  id: 4,
  name: "Idle",
  mode: "DRY_RUN",
  dryRunReason: "EDITED",
  revision: 3,
  maxActionsPerRun: 50,
  graceSeconds: 0,
  matches: 7,
  lastActionAt: null,
  health: {
    state: "FAILING",
    failures: 2,
    diagnostics: [],
    failure: {
      kind: "OUTPUT",
      output: "SET_UPLOAD_LIMIT",
      outputProblem: "TOO_LARGE",
      sizeBytes: null,
      limitBytes: null,
    },
  },
  held: [
    { reason: "NOT_READ", count: 2 },
    { reason: "NO_TRACKER_ANSWER", count: 3 },
  ],
};

test("a rule's row and its page read the same rule", () => {
  const row = toSummary(standing);
  assert.equal(row.heldCount, 5);
  assert.equal(row.failingCount, 2);
  assert.equal(row.matchCount, 7);
  assert.equal(row.health, "FAILING");
  assert.equal(row.lastActionAt, null);
  const page = toStanding(standing);
  assert.equal(page.revision, 3);
  assert.deepEqual(page.held, standing.held);
  assert.equal(page.failure?.outputProblem, "TOO_LARGE");
});

test("a save answers the rule or what was wrong with it", () => {
  const saved = toSaved({ rule: standing, refusal: null });
  assert.ok("rule" in saved && saved.rule.id === 4);
  const refused = toSaved({
    rule: null,
    refusal: {
      diagnostics: [],
      form: {
        conditions: [{ row: 1, problem: "NEGATIVE" }],
        outputs: [],
        whole: "TOO_MANY",
      },
    },
  });
  assert.ok("refusal" in refused);
  assert.deepEqual(refused.refusal.conditions, [{ row: 1, code: "NEGATIVE" }]);
  assert.equal(refused.refusal.whole, "TOO_MANY");
});

test("a check keeps the text it was written as beside what is wrong with it", () => {
  const checked = toCheck({
    passed: false,
    rego: "package rule",
    refusal: {
      diagnostics: [{ code: "SYNTAX", line: 2, column: 5, text: "expected" }],
      form: null,
    },
  });
  assert.equal(checked.rego, "package rule");
  assert.deepEqual(checked.refusal?.diagnostics, [
    { code: "SYNTAX", line: 2, column: 5, text: "expected" },
  ]);
  assert.equal(checked.refusal?.whole, null);
});

test("an action carries its text, its rate, or nothing; no limit is a rate of 0", () => {
  const action = {
    id: 9,
    ruleId: 4,
    jobId: 12,
    kind: "SET_UPLOAD_LIMIT",
    text: null as string | null,
    bytesPerSecond: 0 as number | null,
    result: "APPLIED",
    at: "2026-01-02T03:04:05Z",
  };
  const value = (patch: Partial<typeof action>) =>
    toAction({ ...action, ...patch } as never).value;
  assert.equal(value({}), "0");
  assert.equal(
    value({ kind: "ADD_TAG", text: "seen", bytesPerSecond: null }),
    "seen",
  );
  assert.equal(value({ kind: "PAUSE", bytesPerSecond: null }), null);
  const read = toAction(action as never);
  assert.equal(read.id, "9");
  assert.equal(read.jobId, "12");
  assert.equal(read.at, Date.parse("2026-01-02T03:04:05Z"));
});

test("every outcome of a try is read", () => {
  const result: ApiTryResult = {
    outcome: "NO_MATCH",
    actions: [],
    unknownFacts: [],
    failure: null,
    refusal: null,
  };
  const outcome = (patch: Partial<ApiTryResult>) =>
    toTried({ ...result, ...patch }).outcome;
  for (const kind of ["NO_MATCH", "NO_SUCH_JOB", "REFUSED"]) {
    assert.deepEqual(outcome({ outcome: kind }), { kind });
  }
  assert.deepEqual(
    outcome({
      outcome: "DECIDED",
      actions: [{ kind: "RUN_SCRIPT", text: "31", bytesPerSecond: null }],
    }),
    { kind: "DECIDED", actions: [{ kind: "RUN_SCRIPT", value: "31" }] },
  );
  assert.deepEqual(
    outcome({
      outcome: "HELD",
      unknownFacts: [{ name: "SWARM_SEEDS", reason: "NO_TRACKER_ANSWER" }],
    }),
    {
      kind: "HELD",
      facts: [{ name: "SWARM_SEEDS", reason: "NO_TRACKER_ANSWER" }],
    },
  );
  const failed = outcome({
    outcome: "FAILED",
    failure: {
      kind: "TIME_LIMIT",
      output: null,
      outputProblem: null,
      sizeBytes: null,
      limitBytes: null,
    },
  });
  assert.ok(failed.kind === "FAILED" && failed.failure.kind === "TIME_LIMIT");
  assert.throws(() => outcome({ outcome: "FAILED" }), UnknownRuleValue);
});

test("an output this page does not know is judged by its kind alone", () => {
  const name = readOutputName("OTHER_NEW");
  const schema: BuilderSchema = {
    fields: [],
    heads: [
      {
        name,
        kind: "FLAG",
        max: null,
        maxLength: null,
        maxItems: null,
        destructive: false,
      },
    ],
    maxConditions: 1,
    maxSetItems: 1,
    maxOperandLength: 1,
  };
  const output = { head: name, value: "", values: [] };
  const model = { join: "ALL" as const, conditions: [], outputs: [output] };
  assert.deepEqual(outputProblems(model, schema), []);
  assert.deepEqual(outputProblems(model, { ...schema, heads: [] }), [
    { row: 0, code: "UNFINISHED" },
  ]);
});

test("a form that names what this page does not know is shown and sent back as it came", () => {
  const model: ApiModel = {
    join: "ALL",
    conditions: [
      {
        field: null,
        fact: "SOMETHING_NEW",
        comparison: "IS_TRUE",
        value: "",
        values: [],
      },
    ],
    outputs: [{ name: "OTHER_NEW", value: "", values: [] }],
  };
  const read = toModel(model);
  assert.deepEqual(read.conditions[0]?.entry, {
    section: "FACTS",
    name: "SOMETHING_NEW",
  });
  assert.deepEqual(modelSource(read), {
    model: {
      ...model,
      conditions: [
        {
          fact: "SOMETHING_NEW",
          comparison: "IS_TRUE",
          value: "",
          values: [],
        },
      ],
    },
  });
});

/* ------------------------------------------------------------------- schema */

test("the form is made from what the server lists", () => {
  const parts = toFormParts({
    ruleSchema: {
      fields: [
        {
          field: "STATE",
          fact: null,
          kind: "TEXT",
          choices: ["queued"],
          comparisons: [{ comparison: "IS_ONE_OF", operand: "TEXT_SET" }],
        },
      ],
      outputs: [
        {
          name: "SET_UPLOAD_LIMIT",
          kind: "UINT",
          destructive: false,
          max: 1.8446744073709552e19,
          maxItems: null,
          maxBytes: null,
        },
        {
          name: "ADD_TAGS",
          kind: "TEXT_LIST",
          destructive: false,
          max: null,
          maxItems: 16,
          maxBytes: 64,
        },
      ],
      maxConditions: 32,
      maxSetItems: 64,
      maxOperandBytes: 256,
      keptRevisions: 20,
    },
    ruleTemplates: [
      {
        id: "PAUSE_STALLED",
        model: { join: "ANY", conditions: [], outputs: [] },
      },
    ],
    scriptInstances: [
      { id: "1", name: "On finish", enabled: true, trigger: "QUEUE" },
      { id: "2", name: "By rule", enabled: false, trigger: "RULE" },
    ],
  });
  assert.deepEqual(parts.schema.fields[0], {
    entry: { section: "SUBJECT", name: "STATE" },
    kind: "TEXT",
    choices: ["queued"],
    comparisons: [{ comparison: "IS_ONE_OF", operand: "TEXT_SET" }],
  });
  assert.deepEqual(
    parts.schema.heads.map(({ max, maxItems, maxLength }) => ({
      max,
      maxItems,
      maxLength,
    })),
    [
      { max: "18446744073709551616", maxItems: null, maxLength: null },
      { max: null, maxItems: 16, maxLength: 64 },
    ],
  );
  assert.equal(parts.schema.maxConditions, 32);
  assert.equal(parts.schema.maxOperandLength, 256);
  assert.equal(parts.keptRevisions, 20);
  assert.deepEqual(parts.templates[0]?.model.join, "ANY");
  // Only the script jobs a rule can run.
  assert.deepEqual(parts.scriptJobs, [
    { id: "2", name: "By rule", enabled: false },
  ]);
});

test("a form is sent whole or not at all", () => {
  const condition = {
    entry: { section: "SUBJECT" as const, name: "STATE" as const },
    comparison: "IS_ONE_OF" as const,
    value: "",
    values: ["queued"],
  };
  const outputs = [{ head: "PAUSE" as const, value: "", values: [] }];
  assert.deepEqual(
    modelSource({ join: "ALL", conditions: [condition], outputs }),
    {
      model: {
        join: "ALL",
        conditions: [
          {
            field: "STATE",
            comparison: "IS_ONE_OF",
            value: "",
            values: ["queued"],
          },
        ],
        outputs: [{ name: "PAUSE", value: "", values: [] }],
      },
    },
  );
  assert.equal(
    modelSource({
      join: "ALL",
      conditions: [condition, { ...condition, comparison: "" }],
      outputs,
    }),
    null,
  );
  assert.equal(
    modelSource({
      join: "ALL",
      conditions: [{ ...condition, entry: null }],
      outputs,
    }),
    null,
  );
  assert.equal(
    modelSource({
      join: "ALL",
      conditions: [condition],
      outputs: [...outputs, { head: "", value: "", values: [] }],
    }),
    null,
  );
});

/* ----------------------------------------------------------------- failures */

const refused = (code: string, params?: Record<string, unknown>) => ({
  message: "server words",
  graphQLErrors: [{ message: "server words", extensions: { code, params } }],
});

test("the two moved codes are told from every other refusal", () => {
  assert.ok(countsMoved(errorFailure(refused("RULE_MATCHES_MOVED"))));
  assert.ok(countsMoved(errorFailure(refused("RULE_REVISION_MOVED"))));
  for (const code of ["RULE_REFUSED", "INTERNAL", "NOT_FOUND", "OTHER"]) {
    assert.ok(!countsMoved(errorFailure(refused(code))), code);
  }
  assert.ok(
    !countsMoved(errorFailure({ message: "offline", graphQLErrors: [] })),
  );
  assert.equal(
    refusalMessage(
      englishTranslate,
      refused("RULE_MATCHES_MOVED", { given: 3, found: 5 }),
    ),
    "The number of matches changed from 3 to 5.",
  );
});

test("a code reads as itself, as gone, or as none", () => {
  assert.deepEqual(errorFailure(refused("NOT_FOUND")), { kind: "GONE" });
  const named = errorFailure(refused("RULE_NAME_TAKEN"));
  assert.ok(named.kind === "ERROR" && named.code === "RULE_NAME_TAKEN");
  const unknown = errorFailure(refused("RULE_SOMETHING_NEW"));
  assert.ok(unknown.kind === "ERROR" && unknown.code === null);
});

test("every code of the rules API has a sentence here", () => {
  const codes =
    "RULE_REVISION_MOVED RULE_MATCHES_MOVED RULE_REFUSED RULE_FORM_REFUSED RULE_FORM_TOO_LARGE RULE_TEXT_TOO_LARGE RULE_FIELD_UNKNOWN RULE_NAME_TAKEN RULE_NAME_INVALID RULE_LIMIT_REACHED RULE_REVISIONS_EXHAUSTED RULE_POSITION_INVALID RULES_UNAVAILABLE".split(
      " ",
    );
  const worded = Object.keys(nextEn)
    .filter((key) => /^next\.refusal\.RULES?_/.test(key))
    .sort();
  assert.deepEqual(worded, codes.map(refusalKey).sort());
});

/* -------------------------------------------------------------------- pages */

type Row = { id: string };
const page = (ids: string, next: number | null): Page<Row, number> => ({
  rows: ids === "" ? [] : ids.split(" ").map((id) => ({ id })),
  next,
});

const shownOf = ({ rows, next }: Page<Row, number>) => ({ rows, next });

test("a page goes under the rows held, and an empty one ends the list", () => {
  const held = withNextPage(heldPage(page("1 2", 2)), page("3 4", 4));
  assert.deepEqual(shownOf(held), page("1 2 3 4", 4));
  // A full last page has a cursor with nothing behind it.
  assert.deepEqual(
    shownOf(withNextPage(held, page("", 4))),
    page("1 2 3 4", null),
  );
});

test("new actions go on top of the ones held", () => {
  // All there is, so no row is past what was paged to.
  const held = heldPage(page("5 4", null));
  assert.deepEqual(
    shownOf(withNewest(held, page("6 5 4", null))),
    page("6 5 4", null),
  );
  assert.equal(withNewest(held, page("5 4", null)), held);
  // More happened than one page holds: the rows between are not known.
  const newer = withNewest(held, page("9 8 7", 7));
  assert.deepEqual(newer, heldPage(page("9 8 7", 7)));
  assert.deepEqual(shownOf(withNewest(held, page("", null))), page("", null));
});

// A log of `count` actions, newest first, read in pages of `size`; the cursor
// is the last id of a page.
const log = (count: number, size: number) => (before: number | null) => {
  const from = (before ?? count + 1) - 1;
  const rows = Array.from({ length: Math.min(size, from) }, (_, at) => ({
    id: String(from - at),
  }));
  return { rows, next: rows.length === size ? from - size + 1 : null };
};

test("a log that grows holds no more than was paged to and a page", () => {
  const SIZE = 50;
  for (const paged of [1, 3]) {
    let count = 400;
    let held = heldPage(log(count, SIZE)(null));
    for (let more = 1; more < paged; more += 1) {
      held = withNextPage(held, log(count, SIZE)(held.next));
    }
    const wanted = paged * SIZE;
    for (let turn = 0; turn < 1_000; turn += 1) {
      count += 1 + (turn % 49);
      held = withNewest(held, log(count, SIZE)(null));
      assert.ok(held.rows.length >= wanted);
      assert.ok(held.rows.length < wanted + SIZE);
      assert.ok(held.ends.length <= held.rows.length);
      assert.equal(held.rows[0]?.id, String(count));
    }
    // What went is read again from where the rows now end, with none left out.
    const under = withNextPage(held, log(count, SIZE)(held.next));
    assert.equal(under.rows.length, held.rows.length + SIZE);
    under.rows.forEach((row, at) => assert.equal(row.id, String(count - at)));
  }
});

test("rows are read again up to as many as were held", async () => {
  const asked: (number | null)[] = [];
  const all = [1, 2, 3, 4, 5, 6, 7];
  const read = async (after: number | null) => {
    asked.push(after);
    const rows = all.filter((id) => id > (after ?? 0)).slice(0, 2);
    return {
      ok: true as const,
      value: {
        rows: rows.map((id) => ({ id: String(id) })),
        next: rows.length === 2 ? rows[1]! : null,
      },
    };
  };
  const again = await readAgain(3, read);
  assert.ok(again.ok);
  assert.deepEqual(shownOf(again.value), page("1 2 3 4", 4));
  assert.deepEqual(asked, [null, 2]);
  const failed = { ok: false, failure: { kind: "GONE" } } as const;
  assert.equal(await readAgain(3, async () => failed), failed);
});

/* ------------------------------------------------------------------ address */

test("every place has an address that leads back to it", () => {
  const places: RulesPlace[] = [
    { kind: "list" },
    { kind: "actions" },
    { kind: "new", template: null },
    { kind: "new", template: "TAG_PRIVATE" },
    { kind: "rule", id: 7, tab: "rule" },
    { kind: "rule", id: 7, tab: "matches" },
    { kind: "rule", id: 7, tab: "actions" },
    { kind: "rule", id: 7, tab: "revisions" },
  ];
  for (const place of places) {
    assert.deepEqual(rulesPlace(new URLSearchParams(rulesQuery(place))), place);
  }
  assert.deepEqual(rulesPlace(new URLSearchParams("rule=new")), {
    kind: "new",
    template: null,
  });
  assert.deepEqual(rulesPlace(new URLSearchParams("rule=new&template=other")), {
    kind: "new",
    template: "other",
  });
  for (const query of ["rule=x", "rule=0", "rule=1.5", "view=other"]) {
    assert.deepEqual(rulesPlace(new URLSearchParams(query)), { kind: "list" });
  }
  assert.deepEqual(rulesPlace(new URLSearchParams("rule=3&view=other")), {
    kind: "rule",
    id: 3,
    tab: "rule",
  });
});

/* ----------------------------------------------------------------- requests */

test("a rule that is not there is gone, and so is a revision only when the rule is", async () => {
  const answering = (data: unknown) => {
    const send = () => ({ toPromise: async () => ({ data }) });
    return createRulesClient({ query: send, mutation: send } as never);
  };
  const gone = { ok: false, failure: { kind: "GONE" } };
  assert.deepEqual(await answering({ rule: null }).rule(1), gone);
  assert.deepEqual(await answering({ rule: null }).standing(1), gone);
  assert.deepEqual(await answering({ rule: null }).revision(1, 2), gone);
  assert.deepEqual(
    await answering({ rule: { revision: null } }).revision(1, 2),
    { ok: true, value: null },
  );
});

test("a download is named from the queue before history", async () => {
  const sent: unknown[] = [];
  const client = createRulesClient({
    query: (_: unknown, variables: unknown) => {
      sent.push(variables);
      return {
        toPromise: async () => ({
          data: {
            queueItems: [{ id: 1, displayTitle: "queued" }],
            historyItems: [
              { id: 1, displayTitle: "kept" },
              { id: 2, displayTitle: "finished" },
            ],
          },
        }),
      };
    },
  } as never);
  const names = await client.jobNames(["1", "2", "3"]);
  assert.ok(names.ok);
  assert.deepEqual(
    [...names.value],
    [
      ["1", "queued"],
      ["2", "finished"],
    ],
  );
  assert.deepEqual(sent, [{ ids: [1, 2, 3], first: 3 }]);
});
