// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  readFactName,
  readFieldName,
  readOutputName,
  readTemplateId,
} from "../src/next/data/rules.ts";
import {
  CHOICE_LABELS,
  FIELD_LABELS,
  OUTPUT_LABELS,
  TEMPLATE_LABELS,
  choiceLabel,
  fieldLabel,
  headLabel,
  templateLabel,
} from "../src/next/features/rules/rule-names.ts";
import { eventLabel } from "../src/next/features/webhooks/words.ts";
import { readQueueEvent } from "../src/next/data/script-instances.ts";
import { nextEn } from "../src/next/i18n/en.ts";

const read = (path: string) =>
  readFileSync(new URL(`../../../${path}`, import.meta.url), "utf8");
const t = (key: string) => (nextEn as Record<string, string>)[key] ?? key;

const NAMES = read("engines/weaver-rules/src/job/names.rs");
const API = read("server/crates/weaver-server-api-settings/src/rules/types.rs");
/** The body of an enum: its name, then what is between its braces. */
const body = (source: string, opening: string) => {
  const found = new RegExp(`${opening} \\{\\n([\\s\\S]*?)\\n *\\}`).exec(
    source,
  )?.[1];
  assert.ok(found, `the server's list ${opening}`);
  return found;
};
/** The texts a rule knows a list's members by. */
const texts = (list: string) =>
  [...body(NAMES, `\\n    ${list}`).matchAll(/"([^"]+)"/g)].map(
    (match) => match[1]!,
  );
/** An enum's values as GraphQL writes them. */
const values = (source: string, name: string) =>
  [...body(source, `enum ${name}`).matchAll(/^ *([A-Z]\w*),$/gm)].map((match) =>
    match[1]!.replace(/(?<=[a-z0-9])(?=[A-Z])/g, "_").toUpperCase(),
  );
const sorted = (names: readonly string[]) => [...names].sort();
const upper = (names: readonly string[]) =>
  sorted(names.map((name) => name.toUpperCase()));

test("every field the server's rules read has a label, and nothing else has", () => {
  const names = texts("JobField").concat(texts("JobFact"));
  assert.ok(names.length > 60);
  assert.deepEqual(sorted(Object.keys(FIELD_LABELS)), upper(names));
  assert.deepEqual(
    sorted(Object.keys(FIELD_LABELS)),
    sorted(
      values(API, "RuleFieldNameGql").concat(values(API, "RuleFactNameGql")),
    ),
  );
});

test("every output, template and value of a field has a label", () => {
  assert.deepEqual(sorted(Object.keys(OUTPUT_LABELS)), upper(texts("JobHead")));
  assert.deepEqual(
    sorted(Object.keys(OUTPUT_LABELS)),
    sorted(values(API, "RuleOutputNameGql")),
  );
  const templates = read("engines/weaver-rules/src/job/templates.rs");
  for (const ids of [
    values(templates, "TemplateId"),
    values(API, "RuleTemplateIdGql"),
  ]) {
    assert.deepEqual(sorted(Object.keys(TEMPLATE_LABELS)), sorted(ids));
  }
  for (const [field, list] of [
    ["KIND", "JobKind"],
    ["STATE", "JobState"],
    ["SOURCE", "JobSource"],
    ["VERSION", "JobTorrentVersion"],
    ["TRACKER_STATUSES", "JobTrackerStatus"],
    ["PAUSED_BY", "JobPauser"],
  ] as const) {
    assert.deepEqual(
      sorted(Object.keys(CHOICE_LABELS[field])),
      sorted(texts(list)),
      field,
    );
  }
});

test("every event the server sends has a label", () => {
  const events = /enum ScriptQueueEvent \{([^}]*)\}/
    .exec(read("api/graphql/schema.graphql"))![1]!
    .trim()
    .split(/\s+/)
    .map((named) => readQueueEvent(named)!);
  assert.ok(events.length > 20);
  for (const event of events) {
    assert.notEqual(eventLabel(t, event), `Unknown: ${event}`);
    assert.doesNotMatch(eventLabel(t, event), /_/);
  }
});

test("a name is told in words, with the unit its value is in", () => {
  assert.equal(fieldLabel(t, "SIZE_BYTES"), "Size (B)");
  assert.equal(fieldLabel(t, "PROGRESS_PERCENT"), "Progress (%)");
  assert.equal(choiceLabel(t, "KIND", "usenet_upload"), "Usenet upload");
  assert.equal(headLabel(t, "ADD_TAGS"), t("next.rules.action.ADD_TAG"));
});

test("a name without a label is told as unknown", () => {
  assert.equal(fieldLabel(t, readFieldName("GONE")), "Unknown: GONE");
  assert.equal(fieldLabel(t, readFactName("toString")), "Unknown: toString");
  assert.equal(choiceLabel(t, "KIND", "gone"), "Unknown: gone");
  assert.equal(
    choiceLabel(t, readFieldName("GONE"), "torrent"),
    "Unknown: torrent",
  );
  assert.equal(headLabel(t, readOutputName("GONE")), "Unknown: GONE");
  assert.equal(templateLabel(t, readTemplateId("GONE")), "Unknown: GONE");
  assert.equal(eventLabel(t, readQueueEvent("GONE")!), "Unknown: GONE");
});
