// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { JobStatus } from "@/lib/status-tokens";
import type { JobPhase, JobPhaseProgressData } from "@/lib/job-types";

/**
 * Which of a job's pipeline phases get a progress bar, and when.
 *
 * A job can be in more than one phase at once: weaver extracts a RAR set while
 * the rest of the release is still downloading, so a queue row carries a bar per
 * running phase rather than one for the whole job. Phases also come and go fast.
 * A small archive can extract in under a second, and a bar for every one of
 * those would make the list jump. So a phase earns its bar only after it has
 * run for `PHASE_SETTLE_MS`, and keeps it for as long again after it ends. A
 * phase shorter than that never reaches the queue at all; the job's timeline is
 * where it is recorded.
 *
 * This file is the clock, and the choice of which phase a figure is quoted
 * from, and nothing else, so it can be tested without React.
 */

export const PHASE_SETTLE_MS = 2_000;

/** Pipeline order, which is also the order the bars stack in. */
export const PHASE_ORDER: readonly JobPhase[] = [
  "DOWNLOADING",
  "REPAIRING",
  "EXTRACTING",
  "MOVING",
  "SENDING",
];

/**
 * The phases doing work right now.
 *
 * An extraction that has caught up with the volumes downloaded so far sits at
 * 100% while it waits for the next one. That wait is the download's time, not
 * the extraction's, so it does not count as a running extraction.
 */
export function runningPhases(
  phases: readonly JobPhaseProgressData[],
): JobPhaseProgressData[] {
  const downloading = runningDownload(phases) !== undefined;
  return phases.filter(
    (phase) =>
      phase.totalBytes > 0 &&
      !(
        phase.phase === "EXTRACTING" &&
        downloading &&
        phase.completedBytes >= phase.totalBytes
      ),
  );
}

/** The phase that last reported progress; ties go to the one that started later. */
export function latestPhase(
  phases: readonly JobPhaseProgressData[],
): JobPhaseProgressData | null {
  let latest: JobPhaseProgressData | null = null;
  for (const phase of phases) {
    if (!latest || phase.updatedAtEpochMs >= latest.updatedAtEpochMs) {
      latest = phase;
    }
  }
  return latest;
}

/**
 * The phase whose rate and time left a screen quotes.
 *
 * Weaver stamps every phase in a sample with the same time, so the phase that
 * reported last is only the one that started last: an archive extracting
 * mid-download would win, and it has no download rate to give. While a download
 * is running, its rate is the one that means something.
 */
export function ratePhase(
  phases: readonly JobPhaseProgressData[],
): JobPhaseProgressData | null {
  return runningDownload(phases) ?? latestPhase(phases);
}

function runningDownload(phases: readonly JobPhaseProgressData[]) {
  return phases.find(
    (phase) =>
      phase.phase === "DOWNLOADING" &&
      phase.totalBytes > 0 &&
      phase.completedBytes < phase.totalBytes,
  );
}

export interface PhaseClock {
  /** When the phase was first seen running in its current run. */
  since: number;
  /** When it stopped being seen, while its bar is still held; null while it runs. */
  endedAt: number | null;
  /** Whether it has been running long enough to have a bar. */
  shown: boolean;
  /** Its progress the last time it was seen, which a held bar keeps drawing. */
  last: JobPhaseProgressData;
}

export type PhaseClocks = ReadonlyMap<JobPhase, PhaseClock>;

export interface SettledPhases {
  clocks: PhaseClocks;
  /** The phases to draw, in pipeline order, each with its latest progress. */
  bars: JobPhaseProgressData[];
  /** When the answer next changes with no new data, or null if it will not. */
  nextChangeAt: number | null;
}

/** Advance the clocks to `now`, given the phases running at that moment. */
export function settlePhases(
  previous: PhaseClocks,
  running: readonly JobPhaseProgressData[],
  now: number,
): SettledPhases {
  const clocks = new Map<JobPhase, PhaseClock>();
  const bars: JobPhaseProgressData[] = [];
  let nextChangeAt: number | null = null;
  const due = (at: number) => {
    nextChangeAt = nextChangeAt === null ? at : Math.min(nextChangeAt, at);
  };

  for (const phase of PHASE_ORDER) {
    const current = running.find((entry) => entry.phase === phase);
    const clock = previous.get(phase);

    if (current) {
      // A held bar whose phase comes back keeps its bar; anything else that was
      // not already running starts its settling time now.
      const since =
        clock && (clock.endedAt === null || clock.shown) ? clock.since : now;
      const shown = (clock?.shown ?? false) || now - since >= PHASE_SETTLE_MS;
      clocks.set(phase, { since, endedAt: null, shown, last: current });
      if (shown) {
        bars.push(current);
      } else {
        due(since + PHASE_SETTLE_MS);
      }
      continue;
    }

    // Not running. A phase that never earned a bar is simply forgotten; one that
    // did keeps it until it has been gone for the settling time.
    if (!clock?.shown) {
      continue;
    }
    const endedAt = clock.endedAt ?? now;
    if (now - endedAt >= PHASE_SETTLE_MS) {
      continue;
    }
    clocks.set(phase, { ...clock, endedAt });
    bars.push(clock.last);
    due(endedAt + PHASE_SETTLE_MS);
  }

  return { clocks, bars, nextChangeAt };
}

/**
 * Statuses the pipeline moves between on its own.
 *
 * A change between two of these is the engine at work, and it waits out the
 * settling time before the label follows, for the same reason the bars do. A
 * change to or from anything else (a pause, a queue slot, an outcome) is the
 * answer to something the user did or is waiting on, so it shows at once.
 */
const WORKING_STATUSES: ReadonlySet<JobStatus> = new Set<JobStatus>([
  "DOWNLOADING",
  "STALLED",
  "FETCHING_METADATA",
  "CHECKING_FILES",
  "FETCHING_REPAIR_DATA",
  "FINALIZING_DOWNLOAD",
  "CHECKING",
  "VERIFYING",
  "REPAIRING",
  "EXTRACTING",
  "POST_PROCESSING",
  "MOVING",
  "SENDING",
  "FINALIZING",
]);

export interface StatusClock {
  /** The status the label shows. */
  shown: JobStatus;
  /** A working status the job has moved to, while it settles. */
  pending: JobStatus | null;
  since: number;
}

/**
 * Advance a status label to `now`.
 *
 * `settled` says the new status has already waited out its time somewhere else
 * (its phase has a bar), so the label does not make it wait a second time.
 */
export function settleStatus(
  previous: StatusClock | null,
  status: JobStatus,
  now: number,
  settled = false,
): { clock: StatusClock; nextChangeAt: number | null } {
  if (
    previous === null ||
    settled ||
    status === previous.shown ||
    !WORKING_STATUSES.has(status) ||
    !WORKING_STATUSES.has(previous.shown)
  ) {
    return {
      clock: { shown: status, pending: null, since: now },
      nextChangeAt: null,
    };
  }
  const since = status === previous.pending ? previous.since : now;
  if (now - since >= PHASE_SETTLE_MS) {
    return {
      clock: { shown: status, pending: null, since: now },
      nextChangeAt: null,
    };
  }
  return {
    clock: { shown: previous.shown, pending: status, since },
    nextChangeAt: since + PHASE_SETTLE_MS,
  };
}

/** Everything a job's progress display holds between one update and the next. */
export interface JobProgressState {
  phases: PhaseClocks;
  status: StatusClock | null;
  /** The bars to draw, in pipeline order. */
  bars: JobPhaseProgressData[];
  nextChangeAt: number | null;
}

/** The job's own download figures, which stand in for a download phase weaver no longer reports. */
export interface JobDownloadTotals {
  completedBytes: number;
  totalBytes: number;
  progressPercent: number;
}

/**
 * The download bar a stack is drawn beneath.
 *
 * Weaver stops reporting the download phase once no article is in flight, but a
 * job keeps extracting, repairing or moving after that. Those bars stack under
 * the download's rather than replacing it, so a row does not swap its one bar
 * for another colour; with the phase gone, the job's own totals fill it in.
 */
function withDownloadBar(
  bars: JobPhaseProgressData[],
  download: JobDownloadTotals | null,
  status: JobStatus,
): JobPhaseProgressData[] {
  let stack = bars;
  if (
    download !== null &&
    bars.length > 0 &&
    !bars.some((bar) => bar.phase === "DOWNLOADING")
  ) {
    const at = bars[0].updatedAtEpochMs;
    stack = [
      {
        phase: "DOWNLOADING",
        completedBytes: download.completedBytes,
        totalBytes: download.totalBytes,
        progressPercent: download.progressPercent,
        rateBps: null,
        estimatedRemainingMs: null,
        startedAtEpochMs: at,
        updatedAtEpochMs: at,
      },
      ...bars,
    ];
  }
  // Publishing the delivery means its download is done, even when recovery
  // stayed parked. The byte counts keep saying what actually arrived.
  const complete =
    (download?.progressPercent ?? 0) >= 100 ||
    status === "MOVING" ||
    status === "SENDING" ||
    status === "FINALIZING" ||
    status === "POST_PROCESSING" ||
    status === "COMPLETE" ||
    status === "COMPLETED";
  return complete
    ? stack.map((bar) =>
        bar.phase === "DOWNLOADING"
          ? {
              ...bar,
              progressPercent: 100,
              rateBps: null,
              estimatedRemainingMs: null,
            }
          : bar,
      )
    : stack;
}

export const NO_PROGRESS_STATE: JobProgressState = {
  phases: new Map(),
  status: null,
  bars: [],
  nextChangeAt: null,
};

/**
 * Advance a job's progress display to `now`.
 *
 * On the first update a display sees (a page opened on a job that is already
 * well into a phase), a phase is credited with the time weaver says it has
 * already run. Both ends of that measure are the server's, so it does not
 * depend on the browser's clock agreeing with it.
 */
export function advanceJobProgress(
  previous: JobProgressState,
  status: JobStatus,
  phases: readonly JobPhaseProgressData[],
  now: number,
  download: JobDownloadTotals | null = null,
): JobProgressState {
  const first = previous.status === null;
  let clocks = previous.phases;
  const running = runningPhases(phases);
  if (first) {
    const seeded = new Map<JobPhase, PhaseClock>();
    for (const phase of running) {
      const ran = Math.max(0, phase.updatedAtEpochMs - phase.startedAtEpochMs);
      seeded.set(phase.phase, {
        since: now - ran,
        endedAt: null,
        shown: ran >= PHASE_SETTLE_MS,
        last: phase,
      });
    }
    clocks = seeded;
  }
  const settled = settlePhases(clocks, running, now);

  // Weaver reports an archive that is extracting while the rest of the release
  // downloads as EXTRACTING. Until that extraction has a bar of its own, the
  // download is what the job is visibly doing, so that is what the label says.
  const extractionShown = settled.bars.some(
    (bar) => bar.phase === "EXTRACTING",
  );
  const downloading = phases.some(
    (phase) =>
      phase.phase === "DOWNLOADING" &&
      phase.totalBytes > 0 &&
      phase.completedBytes < phase.totalBytes,
  );
  // The other way round, weaver keeps a job DOWNLOADING for as long as any
  // download-side work lingers, which can outlast the last article while an
  // archive is still being unpacked. Once the download's own bar has gone, the
  // label names the phase the job is visibly in.
  const later = settled.bars
    .filter((bar) => bar.phase !== "DOWNLOADING")
    .at(-1);
  const presented =
    status === "EXTRACTING" && !extractionShown && downloading
      ? "DOWNLOADING"
      : status === "DOWNLOADING" && later && !settled.clocks.has("DOWNLOADING")
        ? later.phase
        : status;
  const label = settleStatus(
    first ? null : previous.status,
    presented,
    now,
    settled.bars.some((bar) => bar.phase === presented),
  );

  const due = [settled.nextChangeAt, label.nextChangeAt].filter(
    (at): at is number => at !== null,
  );
  return {
    phases: settled.clocks,
    status: label.clock,
    bars: withDownloadBar(settled.bars, download, status),
    nextChangeAt: due.length === 0 ? null : Math.min(...due),
  };
}
