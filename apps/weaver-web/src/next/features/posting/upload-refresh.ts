// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  createVisibleInterval,
  documentVisibility,
  type PageVisibility,
  type Timers,
} from "../../data/timers.ts";
import type { UploadPresence } from "../../data/posting-shown.ts";

/** What the Upload section hears from the server: whether any job of each kind is left, whether a run of each kind is under way, and the revision that moves with each job made, changed or gone. */
export type ListPresence = Pick<
  UploadPresence,
  "jobs" | "running" | "torrentJobs" | "torrentRunning" | "revision"
>;

/** Whether two presences differ in anything the Upload section follows. */
export function presenceChanged(
  last: ListPresence,
  next: ListPresence,
): boolean {
  return (
    last.jobs !== next.jobs ||
    last.running !== next.running ||
    last.torrentJobs !== next.torrentJobs ||
    last.torrentRunning !== next.torrentRunning ||
    last.revision !== next.revision
  );
}

export interface UploadRefresh {
  /**
   * The presence the shell holds now, and whether the view polls. A presence
   * that differs from the last one seen reads once, unless the view was
   * polling and still is: its beat covers the change. Unknown presence keeps
   * the last one.
   */
  update(next: ListPresence | null | undefined, polling: boolean): void;
  /** Stop reading and listening. */
  stop(): void;
}

/**
 * When an Upload view (the job list, or one job) is read again. The first
 * read is the view's own, when it opens.
 *
 * - While polling: every `periodMs` while the tab is visible, once when it
 *   shows again, never while it is hidden.
 * - While not: no reading on a beat. Once when the tab shows again, and once
 *   when the presence changes (a job made, paused, resumed, cancelled or
 *   removed elsewhere, a run started or ended), so the view still follows
 *   what happened.
 *
 * A presence change heard while the tab is hidden reads nothing then; the
 * read on return covers it.
 */
export function createUploadRefresh(
  run: () => void,
  periodMs: number,
  visibility: PageVisibility = documentVisibility,
  timers?: Timers,
): UploadRefresh {
  let last: ListPresence | null = null;
  let polling = false;
  let stopInterval: (() => void) | null = null;
  let wasVisible = visibility.visible();

  const sync = () => {
    if (polling && stopInterval === null) {
      stopInterval = createVisibleInterval(run, periodMs, visibility, timers);
    } else if (!polling && stopInterval !== null) {
      stopInterval();
      stopInterval = null;
    }
  };
  // While polling, the interval reads on return itself.
  const unsubscribe = visibility.subscribe(() => {
    const visible = visibility.visible();
    if (visible === wasVisible) return;
    wasVisible = visible;
    if (visible && stopInterval === null) run();
  });

  return {
    update(next, nextPolling) {
      const changed = last !== null && !!next && presenceChanged(last, next);
      if (next)
        last = {
          jobs: next.jobs,
          running: next.running,
          torrentJobs: next.torrentJobs,
          torrentRunning: next.torrentRunning,
          revision: next.revision,
        };
      const beatCovers = polling && nextPolling;
      polling = nextPolling;
      sync();
      if (changed && !beatCovers && visibility.visible()) run();
    },
    stop() {
      unsubscribe();
      if (stopInterval !== null) {
        stopInterval();
        stopInterval = null;
      }
    },
  };
}

/** Many readers behind one refresh: each loaded page of the list adds its own. */
export interface RefreshFanout {
  /** Add a reader; returns a function that removes it. */
  add(read: () => void): () => void;
  /** Call every reader once. */
  run(): void;
}

export function createRefreshFanout(): RefreshFanout {
  const readers = new Set<() => void>();
  return {
    add(read) {
      // Each add is its own entry, so one reader added twice is removed once each.
      const entry = () => read();
      readers.add(entry);
      return () => readers.delete(entry);
    },
    run() {
      for (const read of [...readers]) read();
    },
  };
}
