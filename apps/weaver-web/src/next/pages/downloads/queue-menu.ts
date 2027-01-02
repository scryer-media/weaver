// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { JobPriority } from "@/lib/job-types";
import { picked } from "../../data/named.ts";
import type { ContextMenuEntry } from "@/next/components/ContextMenu";

/** The values a priority or category entry offers. */
type Options<T extends string = string> = readonly {
  value: T;
  label: string;
}[];

/** What both menus need: the entries they share, by name and by action. */
interface SharedLabels {
  pause: string;
  resume: string;
  priority: string;
  category: string;
  copyMagnet: string;
  cancel: string;
}

interface SharedHandlers {
  onPause: () => void;
  onResume: () => void;
  onPriority: (value: JobPriority) => void;
  onCategory: (value: string) => void;
  onCopyMagnet: () => void;
  /** Ask to cancel; the page confirms first. */
  onCancel: () => void;
}

export interface QueueMenuOptions {
  priorities: Options<JobPriority>;
  categories: Options;
}

export interface QueueRowFacts {
  paused: boolean;
  torrent: boolean;
  /** Whether the page shows torrents at all. */
  torrentsOn: boolean;
  /** A torrent that is whole, so other torrents of its files can be looked for. */
  whole: boolean;
  /** Whether the server searches for cross-seeds. */
  crossSeedSearch: boolean;
  /** The job's scripts are running, so they can be stopped. */
  postProcessing: boolean;
  /** The category the job is in, as the category options name it. */
  category: string;
}

export interface QueueRowLabels extends SharedLabels {
  top: string;
  open: string;
  copyName: string;
  searchCrossSeeds: string;
  stopScripts: string;
}

export interface QueueRowHandlers extends SharedHandlers {
  onTop: () => void;
  onOpen: () => void;
  onCopyName: () => void;
  onSearchCrossSeeds: () => void;
  onStopScripts: () => void;
}

export interface QueueSelectionFacts {
  /** A bulk action is under way, so no other starts. */
  busy: boolean;
  copyMagnet: boolean;
}

/** The menu of one queue row. */
export function queueRowMenu(
  facts: QueueRowFacts,
  options: QueueMenuOptions,
  labels: QueueRowLabels,
  handlers: QueueRowHandlers,
): ContextMenuEntry[] {
  const entries: ContextMenuEntry[] = [
    facts.paused
      ? {
          kind: "action",
          id: "resume",
          label: labels.resume,
          icon: "resume",
          onSelect: handlers.onResume,
        }
      : {
          kind: "action",
          id: "pause",
          label: labels.pause,
          icon: "pause",
          onSelect: handlers.onPause,
        },
    {
      kind: "action",
      id: "top",
      label: labels.top,
      icon: "topOfQueue",
      onSelect: handlers.onTop,
    },
    {
      kind: "choice",
      id: "priority",
      label: labels.priority,
      icon: "priority",
      options: options.priorities,
      onSelect: picked(options.priorities, handlers.onPriority),
    },
    {
      kind: "choice",
      id: "category",
      label: labels.category,
      icon: "categories",
      current: facts.category,
      options: options.categories,
      onSelect: handlers.onCategory,
    },
    { kind: "separator" },
    {
      kind: "action",
      id: "open",
      label: labels.open,
      icon: "go",
      onSelect: handlers.onOpen,
    },
    {
      kind: "action",
      id: "copy-name",
      label: labels.copyName,
      icon: "copy",
      onSelect: handlers.onCopyName,
    },
  ];
  if (facts.torrent && facts.torrentsOn) {
    entries.push({
      kind: "action",
      id: "copy-magnet",
      label: labels.copyMagnet,
      icon: "pasteLink",
      onSelect: handlers.onCopyMagnet,
    });
    if (facts.whole && facts.crossSeedSearch) {
      entries.push({
        kind: "action",
        id: "search-cross-seeds",
        label: labels.searchCrossSeeds,
        icon: "search",
        onSelect: handlers.onSearchCrossSeeds,
      });
    }
  }
  if (facts.postProcessing) {
    entries.push({
      kind: "action",
      id: "stop-scripts",
      label: labels.stopScripts,
      icon: "stopScripts",
      onSelect: handlers.onStopScripts,
    });
  }
  entries.push(
    { kind: "separator" },
    {
      kind: "action",
      id: "cancel",
      label: labels.cancel,
      icon: "cancelDownload",
      danger: true,
      onSelect: handlers.onCancel,
    },
  );
  return entries;
}

/** The menu of every ticked row, or of every job the filters match. */
export function queueSelectionMenu(
  facts: QueueSelectionFacts,
  options: QueueMenuOptions,
  labels: SharedLabels,
  handlers: SharedHandlers,
): ContextMenuEntry[] {
  const disabled = facts.busy;
  const entries: ContextMenuEntry[] = [
    {
      kind: "action",
      id: "pause",
      label: labels.pause,
      icon: "pause",
      disabled,
      onSelect: handlers.onPause,
    },
    {
      kind: "action",
      id: "resume",
      label: labels.resume,
      icon: "resume",
      disabled,
      onSelect: handlers.onResume,
    },
    {
      kind: "choice",
      id: "priority",
      label: labels.priority,
      icon: "priority",
      disabled,
      options: options.priorities,
      onSelect: picked(options.priorities, handlers.onPriority),
    },
    {
      kind: "choice",
      id: "category",
      label: labels.category,
      icon: "categories",
      disabled,
      options: options.categories,
      onSelect: handlers.onCategory,
    },
  ];
  if (facts.copyMagnet) {
    entries.push({
      kind: "action",
      id: "copy-magnet",
      label: labels.copyMagnet,
      icon: "pasteLink",
      disabled,
      onSelect: handlers.onCopyMagnet,
    });
  }
  entries.push(
    { kind: "separator" },
    {
      kind: "action",
      id: "cancel",
      label: labels.cancel,
      icon: "cancelDownload",
      danger: true,
      disabled,
      onSelect: handlers.onCancel,
    },
  );
  return entries;
}
