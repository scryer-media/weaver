// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { statusToken } from "../src/lib/status-tokens.ts";
import type { ContextMenuEntry } from "../src/next/components/ContextMenu.tsx";
import {
  queueRowMenu,
  queueSelectionMenu,
} from "../src/next/pages/downloads/queue-menu.ts";

const OPTIONS = {
  priorities: [
    { value: "HIGH", label: "High" },
    { value: "LOW", label: "Low" },
  ],
  categories: [{ value: "", label: "Uncategorised" }],
};

const LABELS = {
  pause: "Pause",
  resume: "Resume",
  top: "Top of queue",
  priority: "Priority",
  category: "Category",
  open: "Open",
  copyName: "Copy name",
  copyMagnet: "Copy magnet link",
  searchCrossSeeds: "Search for cross-seeds",
  stopScripts: "Stop scripts",
  cancel: "Cancel download",
};

/** Handlers that write down which of them ran, and with what. */
function recorder() {
  const calls: string[] = [];
  const note = (name: string) => () => void calls.push(name);
  const noteValue = (name: string) => (value: string) =>
    void calls.push(`${name}:${value}`);
  return {
    calls,
    handlers: {
      onPause: note("pause"),
      onResume: note("resume"),
      onTop: note("top"),
      onPriority: noteValue("priority"),
      onCategory: noteValue("category"),
      onOpen: note("open"),
      onCopyName: note("copy-name"),
      onCopyMagnet: note("copy-magnet"),
      onSearchCrossSeeds: note("search-cross-seeds"),
      onStopScripts: note("stop-scripts"),
      onCancel: note("cancel"),
    },
  };
}

/** Each entry's id in order, a separator as `-`. */
const ids = (entries: readonly ContextMenuEntry[]) =>
  entries.map((entry) => (entry.kind === "separator" ? "-" : entry.id));

/** Choose every entry in turn, a choice by its first value. */
function chooseAll(entries: readonly ContextMenuEntry[]) {
  for (const entry of entries) {
    switch (entry.kind) {
      case "action":
        entry.onSelect();
        break;
      case "choice":
        entry.onSelect(entry.options[0]!.value);
        break;
      case "separator":
        break;
    }
  }
}

function rowMenu(
  job: { status: string; torrent: boolean; whole?: boolean },
  torrentsOn: boolean,
  handlers = recorder().handlers,
  crossSeedSearch = true,
) {
  return queueRowMenu(
    {
      paused: statusToken(job.status) === "paused",
      torrent: job.torrent,
      torrentsOn,
      whole: job.whole ?? false,
      crossSeedSearch,
      postProcessing: job.status === "POST_PROCESSING",
      category: "",
    },
    OPTIONS,
    LABELS,
    handlers,
  );
}

test("a running usenet job offers pause and no torrent or script entry", () => {
  const { calls, handlers } = recorder();
  const entries = rowMenu(
    { status: "DOWNLOADING", torrent: false },
    true,
    handlers,
  );
  assert.deepEqual(ids(entries), [
    "pause",
    "top",
    "priority",
    "category",
    "-",
    "open",
    "copy-name",
    "-",
    "cancel",
  ]);
  chooseAll(entries);
  assert.deepEqual(calls, [
    "pause",
    "top",
    "priority:HIGH",
    "category:",
    "open",
    "copy-name",
    "cancel",
  ]);
});

test("a paused torrent offers resume and its magnet link", () => {
  const { calls, handlers } = recorder();
  const entries = rowMenu({ status: "PAUSED", torrent: true }, true, handlers);
  assert.deepEqual(ids(entries), [
    "resume",
    "top",
    "priority",
    "category",
    "-",
    "open",
    "copy-name",
    "copy-magnet",
    "-",
    "cancel",
  ]);
  chooseAll(entries);
  assert.equal(calls[0], "resume");
  assert.ok(calls.includes("copy-magnet"));
});

test("a torrent offers no magnet link while torrents are off", () => {
  const entries = rowMenu({ status: "PAUSED", torrent: true }, false);
  assert.ok(!ids(entries).includes("copy-magnet"));
});

test("a whole torrent offers a search for its cross-seeds", () => {
  const { calls, handlers } = recorder();
  const whole = { status: "SEEDING", torrent: true, whole: true };
  const entries = rowMenu(whole, true, handlers);
  assert.deepEqual(ids(entries).slice(-4), [
    "copy-magnet",
    "search-cross-seeds",
    "-",
    "cancel",
  ]);
  chooseAll(entries);
  assert.ok(calls.includes("search-cross-seeds"));
  assert.ok(!ids(rowMenu(whole, false)).includes("search-cross-seeds"));
});

test("a whole torrent offers no such search on a server that does not search for cross-seeds", () => {
  const whole = { status: "SEEDING", torrent: true, whole: true };
  const entries = ids(rowMenu(whole, true, recorder().handlers, false));
  assert.ok(entries.includes("copy-magnet"));
  assert.ok(!entries.includes("search-cross-seeds"));
});

test("a job running its scripts offers to stop them", () => {
  const { calls, handlers } = recorder();
  const entries = rowMenu(
    { status: "POST_PROCESSING", torrent: false },
    true,
    handlers,
  );
  assert.deepEqual(ids(entries), [
    "pause",
    "top",
    "priority",
    "category",
    "-",
    "open",
    "copy-name",
    "stop-scripts",
    "-",
    "cancel",
  ]);
  chooseAll(entries);
  assert.ok(calls.includes("stop-scripts"));
});

test("only cancel is a danger entry", () => {
  const dangers = rowMenu({ status: "POST_PROCESSING", torrent: true }, true)
    .filter((entry) => entry.kind === "action" && entry.danger === true)
    .map((entry) => (entry.kind === "separator" ? "-" : entry.id));
  assert.deepEqual(dangers, ["cancel"]);
});

test("the selection menu offers pause and resume both, and magnet links when asked", () => {
  const { calls, handlers } = recorder();
  const entries = queueSelectionMenu(
    { busy: false, copyMagnet: true },
    OPTIONS,
    LABELS,
    handlers,
  );
  assert.deepEqual(ids(entries), [
    "pause",
    "resume",
    "priority",
    "category",
    "copy-magnet",
    "-",
    "cancel",
  ]);
  chooseAll(entries);
  assert.deepEqual(calls, [
    "pause",
    "resume",
    "priority:HIGH",
    "category:",
    "copy-magnet",
    "cancel",
  ]);
  assert.deepEqual(
    ids(
      queueSelectionMenu(
        { busy: false, copyMagnet: false },
        OPTIONS,
        LABELS,
        handlers,
      ),
    ),
    ["pause", "resume", "priority", "category", "-", "cancel"],
  );
});

test("a bulk action under way disables the whole selection menu", () => {
  const disabled = (busy: boolean) =>
    queueSelectionMenu(
      { busy, copyMagnet: true },
      OPTIONS,
      LABELS,
      recorder().handlers,
    ).flatMap((entry) =>
      entry.kind === "separator" ? [] : [entry.disabled === true],
    );
  assert.ok(disabled(true).every((value) => value));
  assert.ok(disabled(false).every((value) => !value));
});
