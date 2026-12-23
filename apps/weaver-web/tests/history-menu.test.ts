// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { ContextMenuEntry } from "../src/next/components/ContextMenu.tsx";
import {
  historyRowMenu,
  historySelectionMenu,
  type HistoryMenuLabels,
  type HistoryRowMenuFacts,
} from "../src/next/data/history-menu.ts";

const labels: HistoryMenuLabels = {
  open: "Open",
  redownload: "Redownload",
  reprocess: "Reprocess",
  rerunScripts: "Rerun scripts",
  copyName: "Copy name",
  archive: "Archive",
  delete: "Delete",
};

const recorder = () => {
  const calls: string[] = [];
  const call = (name: string) => () => {
    calls.push(name);
  };
  return {
    calls,
    handlers: {
      open: call("open"),
      redownload: call("redownload"),
      reprocess: call("reprocess"),
      rerunScripts: call("rerun-scripts"),
      copyName: call("copy-name"),
      archive: call("archive"),
      delete: call("delete"),
    },
  };
};

const rowMenu = (facts: Partial<HistoryRowMenuFacts> = {}) =>
  historyRowMenu(
    {
      locked: false,
      usenet: true,
      archives: true,
      deletes: true,
      scripts: true,
      busy: false,
      ...facts,
    },
    labels,
    recorder().handlers,
  );

/** Each entry's id in order, a separator as `-`. */
const ids = (entries: readonly ContextMenuEntry[]) =>
  entries.map((entry) => (entry.kind === "separator" ? "-" : entry.id));

const disabledIds = (entries: readonly ContextMenuEntry[]) =>
  entries.flatMap((entry) =>
    entry.kind !== "separator" && entry.disabled ? [entry.id] : [],
  );

const dangerIds = (entries: readonly ContextMenuEntry[]) =>
  entries.flatMap((entry) =>
    entry.kind === "action" && entry.danger ? [entry.id] : [],
  );

test("a completed row offers every action, the removals last", () => {
  const entries = rowMenu();
  assert.deepEqual(ids(entries), [
    "open",
    "redownload",
    "reprocess",
    "rerun-scripts",
    "copy-name",
    "-",
    "archive",
    "delete",
  ]);
  assert.deepEqual(disabledIds(entries), []);
  assert.deepEqual(dangerIds(entries), ["archive", "delete"]);
});

test("a row that cannot be archived offers only the delete", () => {
  assert.deepEqual(ids(rowMenu({ archives: false })), [
    "open",
    "redownload",
    "reprocess",
    "rerun-scripts",
    "copy-name",
    "-",
    "delete",
  ]);
});

test("a torrent's row offers no redownload or reprocess", () => {
  assert.deepEqual(ids(rowMenu({ usenet: false })), [
    "open",
    "rerun-scripts",
    "copy-name",
    "-",
    "archive",
    "delete",
  ]);
});

test("a locked row can only be opened and have its name copied", () => {
  const entries = rowMenu({ locked: true, busy: true });
  assert.deepEqual(ids(entries), ["open", "copy-name"]);
  assert.deepEqual(disabledIds(entries), []);
});

test("a busy page keeps the entries and disables the ones that act", () => {
  const entries = rowMenu({ busy: true });
  assert.deepEqual(ids(entries), ids(rowMenu()));
  assert.deepEqual(disabledIds(entries), [
    "redownload",
    "reprocess",
    "rerun-scripts",
    "archive",
    "delete",
  ]);
});

test("the selection offers the bulk actions, archive only with a row to archive", () => {
  const menu = (archives: boolean, busy: boolean) =>
    historySelectionMenu(
      { archives, scripts: true, busy },
      labels,
      recorder().handlers,
    );
  const order = [
    "redownload",
    "reprocess",
    "rerun-scripts",
    "-",
    "archive",
    "delete",
  ];
  assert.deepEqual(ids(menu(true, false)), order);
  assert.deepEqual(disabledIds(menu(true, false)), []);
  assert.deepEqual(dangerIds(menu(true, false)), ["archive", "delete"]);
  assert.deepEqual(ids(menu(false, false)), order);
  assert.deepEqual(disabledIds(menu(false, false)), ["archive"]);
  assert.deepEqual(
    disabledIds(menu(true, true)),
    order.filter((id) => id !== "-"),
  );
});

test("no menu runs scripts again on a server that offers none", () => {
  assert.deepEqual(ids(rowMenu({ scripts: false })), [
    "open",
    "redownload",
    "reprocess",
    "copy-name",
    "-",
    "archive",
    "delete",
  ]);
  assert.deepEqual(ids(rowMenu({ scripts: false, usenet: false })), [
    "open",
    "copy-name",
    "-",
    "archive",
    "delete",
  ]);
  assert.deepEqual(
    ids(
      historySelectionMenu(
        { archives: true, scripts: false, busy: false },
        labels,
        recorder().handlers,
      ),
    ),
    ["redownload", "reprocess", "-", "archive", "delete"],
  );
});

test("every entry runs its own handler", () => {
  const facts = {
    locked: false,
    usenet: true,
    archives: true,
    deletes: true,
    scripts: true,
    busy: false,
  };
  const run = (entries: readonly ContextMenuEntry[]) => {
    for (const entry of entries) {
      if (entry.kind === "action") entry.onSelect();
    }
  };
  const row = recorder();
  const rowEntries = historyRowMenu(facts, labels, row.handlers);
  run(rowEntries);
  assert.deepEqual(
    row.calls,
    ids(rowEntries).filter((id) => id !== "-"),
  );
  const selection = recorder();
  const selectionEntries = historySelectionMenu(
    facts,
    labels,
    selection.handlers,
  );
  run(selectionEntries);
  assert.deepEqual(
    selection.calls,
    ids(selectionEntries).filter((id) => id !== "-"),
  );
});
