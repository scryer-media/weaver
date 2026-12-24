// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  formatRunDuration,
  readTrigger,
  triggerLabel,
} from "../src/next/data/script-runs.ts";
import type { ScriptKind } from "../src/next/data/script-instances.ts";
import { englishTranslate as t } from "./english-translate.ts";

const label = (kind: ScriptKind, event: string) =>
  triggerLabel(t, readTrigger({ kind, event }));

test("a trigger reads in words, whatever it was for", () => {
  assert.equal(label("POST_PROCESSING", "post_processing"), "Post-processing");
  assert.equal(label("SCAN", "scan"), "Scan");
  assert.equal(label("FEED", "feed:12"), "Feed");
  assert.equal(label("SCHEDULER", "scheduler:4"), "Schedule");
  assert.equal(label("RULE", "rule"), "Rule");
});

test("a queue trigger keeps the event that fired it", () => {
  assert.equal(label("QUEUE", "queue:NZB_ADDED"), "Queue · NZB_ADDED");
  assert.equal(
    label("QUEUE", "queue:FILE_DOWNLOADED"),
    "Queue · FILE_DOWNLOADED",
  );
  assert.equal(label("QUEUE", "queue"), "Queue");
  assert.equal(label("QUEUE", "queue:"), "Queue");
});

test("a trigger the screen does not know is shown as the daemon named it", () => {
  assert.equal(label("QUEUE", "queue:NEW_EVENT"), "Queue · NEW_EVENT");
  assert.equal(label("IMPORT" as ScriptKind, "import:3"), "import:3");
  assert.equal(label("IMPORT" as ScriptKind, ""), "");
});

test("a run's duration reads in milliseconds, then seconds, then minutes", () => {
  assert.equal(formatRunDuration(0), "0 ms");
  assert.equal(formatRunDuration(240), "240 ms");
  assert.equal(formatRunDuration(999), "999 ms");
  assert.equal(formatRunDuration(1000), "1.0s");
  assert.equal(formatRunDuration(1500), "1.5s");
  assert.equal(formatRunDuration(59_900), "59.9s");
  assert.equal(formatRunDuration(95_000), "1m 35s");
  assert.equal(formatRunDuration(3_725_000), "1h 2m");
});
