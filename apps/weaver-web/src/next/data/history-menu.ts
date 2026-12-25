// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ContextMenuEntry } from "../components/ContextMenu";

/** The words of every entry, already in the operator's language. */
export interface HistoryMenuLabels {
  open: string;
  redownload: string;
  reprocess: string;
  rerunScripts: string;
  copyName: string;
  archive: string;
  delete: string;
}

/** What one row's menu is decided from. */
export interface HistoryRowMenuFacts {
  /** Handed to a delete or an archive: it can only be opened and copied. */
  locked: boolean;
  /** Only a Usenet job can be downloaded or processed again. */
  usenet: boolean;
  archives: boolean;
  deletes: boolean;
  /** The server offers scripts, so a job's can run again. */
  scripts: boolean;
  /** An action is running, so none starts. */
  busy: boolean;
}

/** What the menu of the ticked rows is decided from. */
export interface HistorySelectionMenuFacts {
  /** At least one ticked row is not archived yet. */
  archives: boolean;
  /** The server offers scripts, so the rows' can run again. */
  scripts: boolean;
  busy: boolean;
}

/** What the ticked rows' menu runs; a row's own menu runs these too. */
export interface HistorySelectionMenuHandlers {
  redownload: () => void;
  reprocess: () => void;
  rerunScripts: () => void;
  archive: () => void;
  delete: () => void;
}

export interface HistoryRowMenuHandlers extends HistorySelectionMenuHandlers {
  open: () => void;
  copyName: () => void;
}

/** The menu of one history row. */
export function historyRowMenu(
  facts: HistoryRowMenuFacts,
  labels: HistoryMenuLabels,
  handlers: HistoryRowMenuHandlers,
): ContextMenuEntry[] {
  const open: ContextMenuEntry = {
    kind: "action",
    id: "open",
    label: labels.open,
    icon: "go",
    onSelect: handlers.open,
  };
  const copyName: ContextMenuEntry = {
    kind: "action",
    id: "copy-name",
    label: labels.copyName,
    icon: "copy",
    onSelect: handlers.copyName,
  };
  if (facts.locked) {
    return [open, copyName];
  }
  const removals: ContextMenuEntry[] = [
    ...(facts.archives ? [archiveEntry(facts.busy, labels, handlers)] : []),
    ...(facts.deletes ? [deleteEntry(facts.busy, labels, handlers)] : []),
  ];
  return [
    open,
    ...(facts.usenet ? fetchEntries(facts.busy, labels, handlers) : []),
    ...(facts.scripts ? [rerunScriptsEntry(facts.busy, labels, handlers)] : []),
    copyName,
    ...(removals.length > 0
      ? [{ kind: "separator" } as const, ...removals]
      : []),
  ];
}

/** The menu of all the ticked rows: the bulk bar's actions. */
export function historySelectionMenu(
  facts: HistorySelectionMenuFacts,
  labels: HistoryMenuLabels,
  handlers: HistorySelectionMenuHandlers,
): ContextMenuEntry[] {
  return [
    ...fetchEntries(facts.busy, labels, handlers),
    ...(facts.scripts ? [rerunScriptsEntry(facts.busy, labels, handlers)] : []),
    { kind: "separator" },
    archiveEntry(facts.busy || !facts.archives, labels, handlers),
    deleteEntry(facts.busy, labels, handlers),
  ];
}

function fetchEntries(
  disabled: boolean,
  labels: HistoryMenuLabels,
  handlers: HistorySelectionMenuHandlers,
): ContextMenuEntry[] {
  return [
    {
      kind: "action",
      id: "redownload",
      label: labels.redownload,
      icon: "redownload",
      disabled,
      onSelect: handlers.redownload,
    },
    {
      kind: "action",
      id: "reprocess",
      label: labels.reprocess,
      icon: "reprocess",
      disabled,
      onSelect: handlers.reprocess,
    },
  ];
}

function rerunScriptsEntry(
  disabled: boolean,
  labels: HistoryMenuLabels,
  handlers: HistorySelectionMenuHandlers,
): ContextMenuEntry {
  return {
    kind: "action",
    id: "rerun-scripts",
    label: labels.rerunScripts,
    icon: "postProcessing",
    disabled,
    onSelect: handlers.rerunScripts,
  };
}

function archiveEntry(
  disabled: boolean,
  labels: HistoryMenuLabels,
  handlers: HistorySelectionMenuHandlers,
): ContextMenuEntry {
  return {
    kind: "action",
    id: "archive",
    label: labels.archive,
    icon: "archive",
    danger: true,
    disabled,
    onSelect: handlers.archive,
  };
}

function deleteEntry(
  disabled: boolean,
  labels: HistoryMenuLabels,
  handlers: HistorySelectionMenuHandlers,
): ContextMenuEntry {
  return {
    kind: "action",
    id: "delete",
    label: labels.delete,
    icon: "remove",
    danger: true,
    disabled,
    onSelect: handlers.delete,
  };
}
