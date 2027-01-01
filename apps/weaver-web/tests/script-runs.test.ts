// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  SCRIPT_STATUSES,
  adapterLabel,
  formatRunDuration,
  isMarkedUnconfined,
  outcomeName,
  readAdapter,
  readOutcome,
  readTrigger,
  readUnconfinedCause,
  triggerLabel,
} from "../src/next/data/script-runs.ts";
import { englishTranslate as t } from "./english-translate.ts";

const label = (kind: string, event: string, queueEvent: string | null = null) =>
  triggerLabel(t, readTrigger({ kind, queueEvent, event }));

test("a trigger reads in words, whatever it was for", () => {
  assert.equal(label("POST_PROCESSING", "post_processing"), "Post-processing");
  assert.equal(label("SCAN", "scan"), "Scan");
  assert.equal(label("FEED", "feed:12"), "Feed");
  assert.equal(label("SCHEDULER", "scheduler:4"), "Schedule");
  assert.equal(label("RULE", "rule"), "Rule");
});

test("a queue trigger keeps the event that fired it", () => {
  assert.equal(
    label("QUEUE", "queue:NZB_ADDED", "NZB_ADDED"),
    "Queue · NZB_ADDED",
  );
  assert.equal(
    label("QUEUE", "queue:FILE_DOWNLOADED", "FILE_DOWNLOADED"),
    "Queue · FILE_DOWNLOADED",
  );
  assert.equal(label("QUEUE", "queue"), "Queue");
});

test("a trigger the screen does not know is shown as the daemon named it", () => {
  assert.equal(
    label("QUEUE", "queue:NEW_EVENT", "NEW_EVENT"),
    "Queue · NEW_EVENT",
  );
  assert.equal(label("IMPORT", "import:3"), "import:3");
  assert.equal(label("IMPORT", ""), "");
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

test("how a run ended is read once, and one the screen does not know keeps its name", () => {
  for (const status of SCRIPT_STATUSES) {
    assert.deepEqual(readOutcome(status), { kind: "KNOWN", status });
    assert.equal(outcomeName(readOutcome(status)), status);
  }
  assert.deepEqual(readOutcome("PAUSED"), { kind: "UNKNOWN", named: "PAUSED" });
  assert.equal(outcomeName(readOutcome("PAUSED")), "PAUSED");
});

test("a run is marked for a cause the host is behind, and for no other", () => {
  const marked = (named: string | null) =>
    isMarkedUnconfined({ unconfinedCause: readUnconfinedCause(named) });
  for (const named of ["KERNEL_TOO_OLD", "DISABLED", "REFUSED"])
    assert.equal(marked(named), true, named);
  for (const named of ["NOT_LINUX", "TURNED_OFF", "GONE", "toString", null])
    assert.equal(marked(named), false, String(named));
  assert.equal(readUnconfinedCause("GONE"), "GONE");
  assert.equal(readUnconfinedCause(null), null);
});

test("an adapter the screen does not know is told as unknown", () => {
  const told = (named: string) => adapterLabel(t, readAdapter(named));
  assert.equal(told("SABNZBD"), "SABnzbd");
  assert.equal(told("NZBGET"), "NZBGet");
  assert.equal(told("GONE"), "Unknown: GONE");
});
