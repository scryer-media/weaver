// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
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
import type { WebhookEvent } from "../src/next/features/webhooks/types.ts";
import { nextEn } from "../src/next/i18n/en.ts";

const read = (path: string) =>
  readFileSync(new URL(`../../../${path}`, import.meta.url), "utf8");
const t = (key: string) => (nextEn as Record<string, string>)[key] ?? key;

const JOB_FACTS = read("engines/weaver-rules/src/job/mod.rs");
const list = (name: string) => {
  const body = new RegExp(
    `const ${name}: [^=]*= &\\[([\\s\\S]*?)\\n?\\];`,
  ).exec(JOB_FACTS)?.[1];
  assert.ok(body, `the server's list ${name}`);
  return body;
};
const quoted = (body: string) =>
  [...body.matchAll(/"([^"]+)"/g)].map((match) => match[1]);
const sorted = (names: readonly string[]) => [...names].sort();

test("every field the server's rules read has a label, and nothing else has", () => {
  const names = quoted(list("FIELDS")).concat(quoted(list("FACTS")));
  assert.ok(names.length > 60);
  assert.deepEqual(sorted(Object.keys(FIELD_LABELS)), sorted(names));
});

test("every output, template and value of a field has a label", () => {
  assert.deepEqual(
    sorted(Object.keys(OUTPUT_LABELS)),
    sorted(quoted(list("HEADS"))),
  );
  const templates = read("engines/weaver-rules/src/job/templates.rs");
  assert.deepEqual(
    sorted(Object.keys(TEMPLATE_LABELS)),
    sorted([...templates.matchAll(/\bid: "([^"]+)"/g)].map((id) => id[1]!)),
  );
  for (const [field, name] of [
    ["kind", "KINDS"],
    ["state", "STATES"],
    ["source", "SOURCES"],
    ["version", "VERSIONS"],
    ["tracker_statuses", "TRACKER_STATUSES"],
    ["paused_by", "PAUSERS"],
  ] as const) {
    assert.deepEqual(
      sorted(Object.keys(CHOICE_LABELS[field])),
      sorted(quoted(list(name))),
      field,
    );
  }
});

test("every event the server sends has a label", () => {
  const events = /enum ScriptQueueEvent \{([^}]*)\}/
    .exec(read("api/graphql/schema.graphql"))![1]!
    .trim()
    .split(/\s+/) as WebhookEvent[];
  assert.ok(events.length > 20);
  for (const event of events) {
    assert.notEqual(eventLabel(t, event), `Unknown: ${event}`);
    assert.doesNotMatch(eventLabel(t, event), /_/);
  }
});

test("a name is told in words, with the unit its value is in", () => {
  assert.equal(fieldLabel(t, "size_bytes"), "Size (B)");
  assert.equal(fieldLabel(t, "progress_percent"), "Progress (%)");
  assert.equal(choiceLabel(t, "kind", "usenet_upload"), "Usenet upload");
  assert.equal(headLabel(t, "add_tags"), t("next.rules.action.ADD_TAG"));
});

test("a name without a label is told as unknown", () => {
  assert.equal(fieldLabel(t, "gone"), "Unknown: gone");
  assert.equal(fieldLabel(t, "toString"), "Unknown: toString");
  assert.equal(choiceLabel(t, "kind", "gone"), "Unknown: gone");
  assert.equal(choiceLabel(t, "gone", "torrent"), "Unknown: torrent");
  assert.equal(headLabel(t, "gone"), "Unknown: gone");
  assert.equal(templateLabel(t, "gone"), "Unknown: gone");
  assert.equal(eventLabel(t, "GONE" as WebhookEvent), "Unknown: GONE");
});
