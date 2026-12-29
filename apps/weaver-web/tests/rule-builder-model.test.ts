// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  addCondition,
  addOutput,
  availableHeads,
  conditionProblems,
  emptyModel,
  everyHeadChosen,
  fieldOf,
  headOf,
  isComplete,
  missingScripts,
  operandOf,
  outputProblems,
  removeCondition,
  removeOutput,
  setConditionComparison,
  setConditionField,
  setConditionValue,
  setConditionValues,
  setJoin,
  setOutputHead,
  setOutputValue,
  setOutputValues,
  type BuilderCondition,
  type BuilderField,
  type BuilderHead,
  type BuilderModel,
  type BuilderOutput,
  type BuilderProblemCode,
  type BuilderSchema,
  type HeadsFor,
  type RuleEntry,
  type RuleFactName,
  type RuleFieldName,
} from "../src/next/features/rules/builder-model.ts";

const NUMERIC: BuilderField["comparisons"] = [
  { comparison: "GREATER_THAN", operand: "NUMBER" },
  { comparison: "EQUALS", operand: "NUMBER" },
  { comparison: "HAS_VALUE", operand: "NONE" },
];
const TEXTUAL: BuilderField["comparisons"] = [
  { comparison: "EQUALS", operand: "TEXT" },
  { comparison: "NOT_EQUALS", operand: "TEXT" },
  { comparison: "IS_ONE_OF", operand: "TEXT_SET" },
  { comparison: "IS_EMPTY", operand: "NONE" },
];
const LISTED: BuilderField["comparisons"] = [
  { comparison: "CONTAINS", operand: "TEXT" },
  { comparison: "NOT_CONTAINS", operand: "TEXT" },
  { comparison: "CONTAINS_ANY", operand: "TEXT_SET" },
  { comparison: "CONTAINS_NONE", operand: "TEXT_SET" },
];

const of = (name: RuleFieldName): RuleEntry => ({ section: "SUBJECT", name });
const fact = (name: RuleFactName): RuleEntry => ({ section: "FACTS", name });

function field(
  entry: RuleEntry,
  kind: BuilderField["kind"],
  comparisons: BuilderField["comparisons"],
  choices: readonly string[] = [],
): BuilderField {
  return { entry, kind, comparisons, choices };
}

function head(
  name: BuilderHead["name"],
  kind: BuilderHead["kind"],
  patch: Partial<BuilderHead> = {},
): BuilderHead {
  return {
    name,
    kind,
    max: null,
    maxLength: null,
    maxItems: null,
    destructive: false,
    ...patch,
  };
}

const schema: BuilderSchema = {
  fields: [
    field(of("CATEGORY"), "TEXT", TEXTUAL),
    field(of("NAME"), "TEXT", TEXTUAL.slice(1)),
    field(of("KIND"), "TEXT", TEXTUAL, ["usenet", "torrent"]),
    field(of("SIZE_BYTES"), "UINT", NUMERIC),
    field(fact("UPLOADED_BYTES"), "UINT", NUMERIC),
    field(fact("ETA_SECONDS"), "INT", NUMERIC),
    field(fact("RATIO"), "FLOAT", NUMERIC),
    field(fact("TRACKER_STATUSES"), "TEXT_LIST", LISTED, ["up", "down", "off"]),
  ],
  heads: [
    head("PAUSE", "FLAG"),
    head("SET_UPLOAD_LIMIT", "UINT", { max: "18446744073709551615" }),
    head("SET_DOWNLOAD_LIMIT", "UINT", { max: "100" }),
    head("ADD_TAGS", "TEXT_LIST", { maxLength: 4, maxItems: 2 }),
    head("REMOVE_TAGS", "TEXT_LIST", { maxLength: 4, maxItems: 2 }),
    head("RESUME", "FLAG"),
    head("RUN_SCRIPT", "TEXT", { maxLength: 8 }),
    head("STOP_SEEDING", "FLAG", { destructive: true }),
  ],
  maxConditions: 3,
  maxSetItems: 2,
  maxOperandLength: 8,
};

const SEARCH = head("SEARCH_CROSS_SEEDS", "FLAG");

const EVERYTHING: HeadsFor = { scripts: true, crossSeedSearch: true };
const NO_SCRIPTS: HeadsFor = { scripts: false, crossSeedSearch: true };
const NO_CROSS_SEED_SEARCH: HeadsFor = {
  scripts: true,
  crossSeedSearch: false,
};

/** `value` with everything in it frozen, so a change made in place throws. */
function frozen<T>(value: T): T {
  if (typeof value === "object" && value !== null) {
    Object.values(value).forEach(frozen);
    Object.freeze(value);
  }
  return value;
}

function condition(patch: Partial<BuilderCondition> = {}): BuilderCondition {
  return {
    entry: null,
    comparison: "",
    value: "",
    values: [],
    ...patch,
  };
}

function output(patch: Partial<BuilderOutput> = {}): BuilderOutput {
  return { head: "", value: "", values: [], ...patch };
}

function model(patch: Partial<BuilderModel> = {}): BuilderModel {
  return frozen({ ...emptyModel(), ...patch });
}

const category = condition({
  entry: of("CATEGORY"),
  comparison: "NOT_EQUALS",
  value: "tv",
});

test("a new form holds one unfinished row of each", () => {
  assert.deepEqual(emptyModel(), {
    join: "ALL",
    conditions: [condition()],
    outputs: [output()],
  });
  assert.notEqual(emptyModel().conditions[0], emptyModel().conditions[0]);
});

test("a field is found by its section and its name", () => {
  const facts = condition({ entry: fact("UPLOADED_BYTES") });
  assert.equal(fieldOf(schema, facts), schema.fields[4]);
  assert.equal(fieldOf(schema, condition()), null);
  assert.equal(fieldOf(schema, condition({ entry: fact("COMMENT") })), null);
  assert.equal(
    headOf(schema, output({ head: "SET_UPLOAD_LIMIT" })),
    schema.heads[1],
  );
  assert.equal(headOf(schema, output()), null);
});

test("a condition's operand follows its comparison", () => {
  assert.equal(operandOf(schema, category), "TEXT");
  assert.equal(
    operandOf(schema, { ...category, comparison: "IS_ONE_OF" }),
    "TEXT_SET",
  );
  assert.equal(operandOf(schema, { ...category, comparison: "IS_TRUE" }), null);
  assert.equal(operandOf(schema, condition()), null);
});

test("another field of the same kind keeps a comparison it offers", () => {
  const before = model({ conditions: [category] });
  assert.deepEqual(
    setConditionField(before, 0, of("NAME"), schema).conditions,
    [{ ...category, entry: of("NAME") }],
  );
  const equals = model({
    conditions: [{ ...category, comparison: "EQUALS" }],
  });
  // The title does not offer EQUALS.
  assert.deepEqual(
    setConditionField(equals, 0, of("NAME"), schema).conditions,
    [condition({ entry: of("NAME") })],
  );
});

test("a field of another kind clears the rest of the row", () => {
  const before = model({
    conditions: [{ ...category, comparison: "EQUALS", value: "12" }],
  });
  // The size offers EQUALS too, of a number.
  assert.deepEqual(
    setConditionField(before, 0, fact("UPLOADED_BYTES"), schema).conditions,
    [condition({ entry: fact("UPLOADED_BYTES") })],
  );
  assert.deepEqual(
    setConditionField(model(), 0, fact("UPLOADED_BYTES"), schema).conditions,
    [condition({ entry: fact("UPLOADED_BYTES") })],
  );
});

test("a comparison keeps the operand only when it is of the same kind", () => {
  const before = model({ conditions: [category] });
  assert.deepEqual(
    setConditionComparison(before, 0, "EQUALS", schema).conditions,
    [{ ...category, comparison: "EQUALS" }],
  );
  assert.deepEqual(
    setConditionComparison(before, 0, "IS_ONE_OF", schema).conditions,
    [{ ...category, comparison: "IS_ONE_OF", value: "" }],
  );
  const set = model({
    conditions: [
      { ...category, comparison: "IS_ONE_OF", value: "", values: ["tv"] },
    ],
  });
  assert.deepEqual(
    setConditionComparison(set, 0, "IS_EMPTY", schema).conditions,
    [{ ...category, comparison: "IS_EMPTY", value: "" }],
  );
});

test("a condition's value changes its own row alone", () => {
  const before = model({ conditions: [category, category] });
  assert.deepEqual(
    setConditionValue(before, 1, "films").conditions.map((row) => row.value),
    ["tv", "films"],
  );
  assert.deepEqual(
    setConditionValues(before, 0, ["a", "b"]).conditions.map(
      (row) => row.values,
    ),
    [["a", "b"], []],
  );
  assert.deepEqual(setConditionValue(before, 7, "films"), before);
});

test("conditions are added up to the schema's limit", () => {
  let current = model();
  current = addCondition(current, schema);
  current = addCondition(current, schema);
  assert.equal(current.conditions.length, 3);
  assert.equal(addCondition(current, schema), current);
});

test("the last condition is cleared rather than removed", () => {
  const two = model({ conditions: [category, condition()] });
  assert.deepEqual(removeCondition(two, 1).conditions, [category]);
  assert.deepEqual(removeCondition(two, 0).conditions, [condition()]);
  assert.deepEqual(
    removeCondition(model({ conditions: [category] }), 0).conditions,
    [condition()],
  );
  assert.deepEqual(removeCondition(two, 5), two);
});

test("the join changes alone", () => {
  const before = model({ conditions: [category] });
  assert.deepEqual(setJoin(before, "ANY"), { ...before, join: "ANY" });
});

test("a head is offered to one row only, in the schema's order", () => {
  const before = model({
    outputs: [
      output({ head: "SET_UPLOAD_LIMIT" }),
      output({ head: "PAUSE" }),
      output(),
    ],
  });
  const names = (row: number) =>
    availableHeads(before, schema, row, EVERYTHING).map((entry) => entry.name);
  assert.deepEqual(names(0), [
    "SET_UPLOAD_LIMIT",
    "SET_DOWNLOAD_LIMIT",
    "ADD_TAGS",
    "REMOVE_TAGS",
    "RESUME",
    "RUN_SCRIPT",
    "STOP_SEEDING",
  ]);
  assert.deepEqual(names(2), [
    "SET_DOWNLOAD_LIMIT",
    "ADD_TAGS",
    "REMOVE_TAGS",
    "RESUME",
    "RUN_SCRIPT",
    "STOP_SEEDING",
  ]);
});

test("a search for cross-seeds is offered to a new output only where the server searches for them", () => {
  const searches = { ...schema, heads: [...schema.heads, SEARCH] };
  const search = output({ head: "SEARCH_CROSS_SEEDS" });
  const offers = (current: BuilderModel, server: HeadsFor) =>
    availableHeads(current, searches, 0, server).includes(SEARCH);
  assert.equal(offers(model(), EVERYTHING), true);
  assert.equal(offers(model(), NO_CROSS_SEED_SEARCH), false);
  assert.equal(
    offers(model({ outputs: [search] }), NO_CROSS_SEED_SEARCH),
    true,
  );
  const rest = model({
    outputs: schema.heads.map((entry) => output({ head: entry.name })),
  });
  assert.equal(everyHeadChosen(rest, searches, EVERYTHING), false);
  assert.equal(everyHeadChosen(rest, searches, NO_CROSS_SEED_SEARCH), true);
});

test("running a script is offered to a new output only where scripts are", () => {
  const heads = (current: BuilderModel, row: number, offered: boolean) =>
    availableHeads(current, schema, row, offered ? EVERYTHING : NO_SCRIPTS).map(
      (entry) => entry.name,
    );
  const fresh = model();
  assert.deepEqual(
    heads(fresh, 0, true),
    schema.heads.map((entry) => entry.name),
  );
  assert.deepEqual(
    heads(fresh, 0, false),
    schema.heads
      .map((entry) => entry.name)
      .filter((name) => name !== "RUN_SCRIPT"),
  );
});

test("an output that runs a script keeps its head where scripts are not offered", () => {
  const run = output({ head: "RUN_SCRIPT", value: "31" });
  const stored = frozen(model({ outputs: [run] }));
  assert.ok(
    availableHeads(stored, schema, 0, NO_SCRIPTS).some(
      (entry) => entry.name === "RUN_SCRIPT",
    ),
  );
  assert.equal(headOf(schema, run)?.name, "RUN_SCRIPT");
  const added = addOutput(stored, schema, NO_SCRIPTS);
  assert.deepEqual(added.outputs, [run, output()]);
  assert.ok(
    !availableHeads(added, schema, 1, NO_SCRIPTS).some(
      (entry) => entry.name === "RUN_SCRIPT",
    ),
  );
});

test("a head of another kind clears the value", () => {
  const before = model({
    outputs: [output({ head: "SET_UPLOAD_LIMIT", value: "5" })],
  });
  assert.deepEqual(
    setOutputHead(before, 0, "SET_DOWNLOAD_LIMIT", schema).outputs,
    [output({ head: "SET_DOWNLOAD_LIMIT", value: "5" })],
  );
  assert.deepEqual(setOutputHead(before, 0, "RUN_SCRIPT", schema).outputs, [
    output({ head: "RUN_SCRIPT" }),
  ]);
});

test("a head another row has is refused", () => {
  const before = model({ outputs: [output({ head: "PAUSE" }), output()] });
  assert.equal(setOutputHead(before, 1, "PAUSE", schema), before);
});

test("an output's value changes its own row alone", () => {
  const before = model({ outputs: [output(), output()] });
  assert.deepEqual(setOutputValue(before, 1, "5").outputs, [
    output(),
    output({ value: "5" }),
  ]);
  assert.deepEqual(setOutputValues(before, 0, ["a"]).outputs, [
    output({ values: ["a"] }),
    output(),
  ]);
});

test("outputs are added until every head is chosen", () => {
  assert.equal(addOutput(model(), schema, EVERYTHING).outputs.length, 2);
  const full = model({
    outputs: schema.heads.map((entry) => output({ head: entry.name })),
  });
  assert.equal(everyHeadChosen(full, schema, EVERYTHING), true);
  assert.equal(addOutput(full, schema, EVERYTHING), full);

  const noScript = model({
    outputs: full.outputs.filter((entry) => entry.head !== "RUN_SCRIPT"),
  });
  assert.equal(everyHeadChosen(noScript, schema, EVERYTHING), false);
  assert.equal(everyHeadChosen(noScript, schema, NO_SCRIPTS), true);
  assert.equal(addOutput(noScript, schema, NO_SCRIPTS), noScript);
});

test("the last output is cleared rather than removed", () => {
  const pause = output({ head: "PAUSE" });
  const two = model({ outputs: [pause, output({ head: "STOP_SEEDING" })] });
  assert.deepEqual(removeOutput(two, 1).outputs, [pause]);
  assert.deepEqual(removeOutput(model({ outputs: [pause] }), 0).outputs, [
    output(),
  ]);
});

/** The problem of a lone condition. */
function problemOf(
  patch: Partial<BuilderCondition>,
): BuilderProblemCode | undefined {
  return conditionProblems(model({ conditions: [condition(patch)] }), schema)[0]
    ?.code;
}

test("a condition is unfinished until the schema lists all of it", () => {
  assert.equal(problemOf({}), "UNFINISHED");
  assert.equal(problemOf({ ...category, entry: of("TAGS") }), "UNFINISHED");
  assert.equal(problemOf({ ...category, comparison: "" }), "UNFINISHED");
  assert.equal(problemOf({ ...category, comparison: "IS_TRUE" }), "UNFINISHED");
  assert.equal(
    problemOf({ ...category, comparison: "IS_EMPTY", value: "" }),
    undefined,
  );
});

test("a number is judged by its field's kind", () => {
  const cases: [RuleFactName, string, BuilderProblemCode | undefined][] = [
    ["UPLOADED_BYTES", "", "EMPTY"],
    ["UPLOADED_BYTES", "0", undefined],
    ["UPLOADED_BYTES", "18446744073709551615", undefined],
    ["UPLOADED_BYTES", "18446744073709551616", "TOO_LARGE"],
    ["ETA_SECONDS", "9223372036854775807", undefined],
    ["ETA_SECONDS", "9223372036854775808", "TOO_LARGE"],
    ["ETA_SECONDS", "-9223372036854775808", undefined],
    ["ETA_SECONDS", "-9223372036854775809", "TOO_LARGE"],
    ["RATIO", "18446744073709551615.5", undefined],
    ["RATIO", "-18446744073709551616", "TOO_LARGE"],
    ["UPLOADED_BYTES", "1.5", "NOT_WHOLE"],
    ["UPLOADED_BYTES", "-1.5", "NOT_WHOLE"],
    ["UPLOADED_BYTES", "-1", "NEGATIVE"],
    ["UPLOADED_BYTES", "1e5", "NOT_A_NUMBER"],
    ["UPLOADED_BYTES", " 5", "NOT_A_NUMBER"],
    ["UPLOADED_BYTES", "+5", "NOT_A_NUMBER"],
    ["UPLOADED_BYTES", "007", "NOT_A_NUMBER"],
    ["UPLOADED_BYTES", "00", "NOT_A_NUMBER"],
    ["ETA_SECONDS", "-07", "NOT_A_NUMBER"],
    ["RATIO", "01.5", "NOT_A_NUMBER"],
    ["RATIO", "0.5", undefined],
    ["ETA_SECONDS", "-1", undefined],
    ["ETA_SECONDS", "1.0", "NOT_WHOLE"],
    ["RATIO", "1", undefined],
    ["RATIO", "-1.123456", undefined],
    ["RATIO", "1.1234567", "TOO_LONG"],
    ["RATIO", "1.", "NOT_A_NUMBER"],
    ["RATIO", ".5", "NOT_A_NUMBER"],
    ["RATIO", "NaN", "NOT_A_NUMBER"],
  ];
  for (const [name, value, expected] of cases) {
    assert.equal(
      problemOf({ entry: fact(name), comparison: "GREATER_THAN", value }),
      expected,
      `${name} ${value}`,
    );
  }
});

test("a text operand is bounded in bytes and held to its choices", () => {
  assert.equal(problemOf({ ...category, value: "" }), "EMPTY");
  assert.equal(problemOf({ ...category, value: "12345678" }), undefined);
  assert.equal(problemOf({ ...category, value: "123456789" }), "TOO_LONG");
  // Three characters of three bytes each.
  assert.equal(problemOf({ ...category, value: "映画館" }), "TOO_LONG");
  assert.equal(problemOf({ ...category, value: "映画" }), undefined);
  const protocol = { ...category, entry: of("KIND") };
  assert.equal(problemOf({ ...protocol, value: "torrent" }), undefined);
  assert.equal(problemOf({ ...protocol, value: "ftp" }), "NOT_A_CHOICE");
  assert.equal(problemOf({ ...protocol, value: "" }), "EMPTY");
});

test("a set of texts is bounded in length and in number", () => {
  const set = { ...category, comparison: "IS_ONE_OF" as const, value: "" };
  assert.equal(problemOf({ ...set, values: [] }), "EMPTY");
  assert.equal(problemOf({ ...set, values: ["a", ""] }), "EMPTY");
  assert.equal(problemOf({ ...set, values: ["a", "b"] }), undefined);
  assert.equal(problemOf({ ...set, values: ["a", "b", "c"] }), "TOO_MANY");
  assert.equal(
    problemOf({ ...set, values: ["a", "b", "123456789"] }),
    "TOO_LONG",
  );
});

test("a list's operands are held to the choices of its items", () => {
  const statuses = condition({ entry: fact("TRACKER_STATUSES") });
  for (const comparison of ["CONTAINS", "NOT_CONTAINS"] as const) {
    const one = { ...statuses, comparison };
    assert.equal(problemOf({ ...one, value: "up" }), undefined);
    assert.equal(problemOf({ ...one, value: "Up" }), "NOT_A_CHOICE");
    assert.equal(problemOf({ ...one, value: "" }), "EMPTY");
  }
  for (const comparison of ["CONTAINS_ANY", "CONTAINS_NONE"] as const) {
    const set = { ...statuses, comparison };
    assert.equal(problemOf({ ...set, values: ["up", "off"] }), undefined);
    assert.equal(problemOf({ ...set, values: ["up", "x"] }), "NOT_A_CHOICE");
    assert.equal(problemOf({ ...set, values: [] }), "EMPTY");
  }
  // A text with choices is held to them in a set as well.
  const protocol = condition({
    entry: of("KIND"),
    comparison: "IS_ONE_OF",
    values: ["usenet", "ftp"],
  });
  assert.equal(problemOf(protocol), "NOT_A_CHOICE");
});

test("a tag is refused when it is blank, holds a comma, or is both added and removed", () => {
  const add = (...values: string[]) => output({ head: "ADD_TAGS", values });
  const remove = (...values: string[]) =>
    output({ head: "REMOVE_TAGS", values });
  const cases: [BuilderOutput[], ReturnType<typeof outputProblems>][] = [
    [[add(" ")], [{ row: 0, code: "EMPTY" }]],
    [[remove("a,b", " ")], [{ row: 0, code: "EMPTY" }]],
    [[remove("a,b")], [{ row: 0, code: "UNREPRESENTABLE" }]],
    [[add("a"), remove("b")], []],
    [[add("a", "b"), remove("c", " b")], [{ row: 1, code: "DUPLICATE" }]],
    // It is the row that removes, wherever it stands.
    [[remove("a"), add("a")], [{ row: 0, code: "DUPLICATE" }]],
    // A sound tag beside a refused one still counts as added.
    [
      [add("a", "b,"), remove("a")],
      [
        { row: 0, code: "UNREPRESENTABLE" },
        { row: 1, code: "DUPLICATE" },
      ],
    ],
    // A row with a problem of its own is judged against no other.
    [[add("a", "abcde"), remove("a")], [{ row: 0, code: "TOO_LONG" }]],
  ];
  for (const [outputs, expected] of cases) {
    assert.deepEqual(
      outputProblems(model({ outputs }), schema),
      expected,
      JSON.stringify(outputs),
    );
  }
});

test("a pause and a resume together are the later row's problem", () => {
  const pause = output({ head: "PAUSE" });
  const resume = output({ head: "RESUME" });
  const between = output({ head: "SET_DOWNLOAD_LIMIT", value: "5" });
  for (const outputs of [
    [pause, between, resume],
    [resume, between, pause],
  ]) {
    assert.deepEqual(outputProblems(model({ outputs }), schema), [
      { row: 2, code: "DUPLICATE" },
    ]);
  }
});

test("a script job that is gone marks its row, and one turned off does not", () => {
  const jobs = [
    { id: "1", name: "Notify", enabled: true },
    { id: "2", name: "Notify", enabled: false },
  ];
  const run = (value: string) => output({ head: "RUN_SCRIPT", value });
  const marked = (value: string) =>
    missingScripts(model({ outputs: [run(value)] }), jobs);
  assert.deepEqual(marked("1"), []);
  assert.deepEqual(marked("2"), []);
  assert.deepEqual(marked(""), []);
  assert.deepEqual(marked("9"), [{ row: 0, code: "NOT_A_CHOICE" }]);
  assert.deepEqual(
    missingScripts(
      model({ outputs: [output({ head: "SET_UPLOAD_LIMIT", value: "9" })] }),
      jobs,
    ),
    [],
  );
});

test("an output is judged by its head", () => {
  const cases: [Partial<BuilderOutput>, BuilderProblemCode | undefined][] = [
    [{}, "UNFINISHED"],
    [{ head: "PAUSE" }, undefined],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "" }, "EMPTY"],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "x" }, "NOT_A_NUMBER"],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "-101.5" }, "NOT_WHOLE"],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "-101" }, "NEGATIVE"],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "100" }, undefined],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "007" }, "NOT_A_NUMBER"],
    [{ head: "SET_DOWNLOAD_LIMIT", value: "101" }, "TOO_LARGE"],
    // Next to each other past what a JavaScript number tells apart.
    [{ head: "SET_UPLOAD_LIMIT", value: "18446744073709551615" }, undefined],
    [{ head: "SET_UPLOAD_LIMIT", value: "18446744073709551616" }, "TOO_LARGE"],
    [{ head: "RUN_SCRIPT", value: "" }, "EMPTY"],
    [{ head: "RUN_SCRIPT", value: "映画館" }, "TOO_LONG"],
    [{ head: "ADD_TAGS", values: [] }, "EMPTY"],
    [{ head: "ADD_TAGS", values: ["a", "b"] }, undefined],
    [{ head: "ADD_TAGS", values: ["a", "b", "c"] }, "TOO_MANY"],
    [{ head: "ADD_TAGS", values: ["abcde"] }, "TOO_LONG"],
  ];
  for (const [patch, expected] of cases) {
    assert.equal(
      outputProblems(model({ outputs: [output(patch)] }), schema)[0]?.code,
      expected,
      JSON.stringify(patch),
    );
  }
});

test("an output the schema does not list is unfinished", () => {
  assert.deepEqual(
    outputProblems(model({ outputs: [output({ head: "PAUSE" })] }), {
      ...schema,
      heads: [],
    }),
    [{ row: 0, code: "UNFINISHED" }],
  );
});

test("a text the source cannot hold is refused", () => {
  const refused = [
    "a\u0000",
    "a\u001f",
    "a\tb",
    "a\u007f",
    "a\u009f",
    "a\u2028",
    "a\u2029",
    "a\ud800",
    "\udc00a",
  ];
  for (const value of refused) {
    const shown = JSON.stringify(value);
    assert.equal(problemOf({ ...category, value }), "UNREPRESENTABLE", shown);
    assert.equal(
      problemOf({
        ...category,
        comparison: "IS_ONE_OF",
        value: "",
        values: ["tv", value],
      }),
      "UNREPRESENTABLE",
      shown,
    );
    for (const set of [
      output({ head: "RUN_SCRIPT", value }),
      output({ head: "ADD_TAGS", values: [value] }),
    ]) {
      assert.deepEqual(
        outputProblems(model({ outputs: [set] }), schema),
        [{ row: 0, code: "UNREPRESENTABLE" }],
        shown,
      );
    }
  }
  // A whole pair, and the characters next to the refused ranges.
  for (const value of ["\u{1f3ac}", " ~", "\u00a0", "\u2027"]) {
    assert.equal(problemOf({ ...category, value }), undefined);
  }
});

test("a head set twice is the later row's problem", () => {
  const pause = output({ head: "PAUSE" });
  assert.deepEqual(
    outputProblems(model({ outputs: [pause, pause, pause] }), schema),
    [
      { row: 1, code: "DUPLICATE" },
      { row: 2, code: "DUPLICATE" },
    ],
  );
  // Two rows with no head yet are unfinished, and a problem of the value comes first.
  const priority = output({ head: "SET_DOWNLOAD_LIMIT", value: "5" });
  assert.deepEqual(
    outputProblems(
      model({
        outputs: [output(), output(), priority, { ...priority, value: "" }],
      }),
      schema,
    ),
    [
      { row: 0, code: "UNFINISHED" },
      { row: 1, code: "UNFINISHED" },
      { row: 3, code: "EMPTY" },
    ],
  );
});

test("each problem names its row, one for a row", () => {
  assert.deepEqual(
    conditionProblems(
      model({
        conditions: [condition(), category, { ...category, value: "" }],
      }),
      schema,
    ),
    [
      { row: 0, code: "UNFINISHED" },
      { row: 2, code: "EMPTY" },
    ],
  );
});

test("a form is complete with a sound condition and a sound output", () => {
  const outputs = [output({ head: "PAUSE" })];
  const whole = model({ conditions: [category], outputs });
  assert.equal(isComplete(whole, schema), true);
  assert.equal(isComplete(model(), schema), false);
  assert.equal(isComplete({ ...whole, conditions: [] }, schema), false);
  assert.equal(isComplete({ ...whole, outputs: [] }, schema), false);
  assert.equal(
    isComplete({ ...whole, outputs: [...outputs, output()] }, schema),
    false,
  );
});
