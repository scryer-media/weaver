// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  criticalHealthMilli,
  healthTone,
  type HealthTone,
} from "@/lib/health-tone";
import type { JobData, JobPhase, JobPhaseProgressData } from "@/lib/job-types";
import type { TorrentData } from "@/lib/torrents";
import type { TvFact, TvWork } from "../components/tv-page";
import type { DownloadSummaryData } from "../data/download-summary";
import {
  EM_DASH,
  formatCount,
  formatDuration,
  formatRate,
  formatSize,
  formatSpan,
  formatWhen,
} from "../data/format";
import { statusColor, WV } from "../data/palette";
import { shareWait } from "../data/wait-reason";
import { transferNote } from "../features/torrents/general";
import {
  seedingLead,
  torrentFacts,
  type TvJobAction,
  type TvJobView,
} from "./TvJobDetail";

const HEALTH_COLOR: Record<HealthTone, string> = {
  good: WV.accent,
  warn: WV.warn,
  low: WV.orange,
  failing: WV.error,
};

function workLabel(t: Translate, phase: JobPhase): string {
  switch (phase) {
    case "DOWNLOADING":
      return t("next.job.downloaded");
    case "REPAIRING":
      return t("next.integrity.repaired");
    case "EXTRACTING":
      return t("next.download.extracted");
    case "MOVING":
      return t("phase.moving");
    case "SENDING":
      return t("phase.sending");
  }
}

/** What the TV app's page of a job shows, from what the job reports. */
export function tvView({
  t,
  job,
  torrent,
  routeName,
  inQueue,
  finished,
  state,
  cause,
  bars,
  payload,
  phase,
  completedAt,
  elapsedMs,
  downloadMs,
  repaired,
  fileCount,
  outputDir,
  summary,
  actions,
}: {
  t: Translate;
  job: JobData;
  torrent: TorrentData | null;
  /** The name of the route the torrent takes; null while there is none known. */
  routeName: string | null;
  inQueue: boolean;
  /** The job is over: its actions and figures are those of history. */
  finished: boolean;
  state: { label: string; color: string };
  cause: string | null;
  bars: readonly { phase: JobPhase; progressPercent: number }[];
  payload: { done: number; total: number };
  phase: JobPhaseProgressData | null;
  completedAt: number | null;
  elapsedMs: number | null;
  downloadMs: number | null;
  repaired: boolean;
  fileCount: number;
  outputDir: string | null;
  summary: Pick<DownloadSummaryData, "recovery" | "post"> | null;
  actions: readonly TvJobAction[];
}): TvJobView {
  const isTorrent = job.protocol === "TORRENT";
  const usenet = (job.protocol ?? "NZB") === "NZB";
  const seeding = torrent !== null && torrent.progress >= 1 && !finished;
  const download = bars.find((bar) => bar.phase === "DOWNLOADING");
  const percent = Math.max(
    0,
    Math.min(100, download?.progressPercent ?? job.progress * 100),
  );
  const repair = bars.find((bar) => bar.phase === "REPAIRING");
  const size = t("next.job.sizeOf", {
    done: formatSize(payload.done),
    total: formatSize(payload.total),
  });
  const leftSeconds = isTorrent
    ? (torrent?.etaSeconds ?? null)
    : phase?.estimatedRemainingMs
      ? phase.estimatedRemainingMs / 1000
      : null;
  const left =
    leftSeconds === null
      ? null
      : t("next.job.remaining", { duration: formatDuration(leftSeconds) });
  const seeds = seeding ? seedingLead(t, torrent) : null;
  const work: TvWork[] = isTorrent
    ? []
    : [
        {
          id: "DOWNLOADING",
          label: workLabel(t, "DOWNLOADING"),
          percent,
          color: cause === null ? statusColor("DOWNLOADING") : WV.error,
        },
        ...bars
          .filter((bar) => bar.phase !== "DOWNLOADING")
          .map((bar) => ({
            id: bar.phase,
            label: workLabel(t, bar.phase),
            percent: bar.progressPercent,
            color: statusColor(bar.phase),
          })),
      ];
  return {
    place: inQueue ? "/" : "/history",
    kind: `${t(isTorrent ? "next.protocol.torrent" : "next.protocol.nzbTag")} · ${t(
      inQueue ? "next.nav.downloads" : "next.nav.history",
    )}`,
    state,
    title: job.displayTitle || job.name,
    lead: finished
      ? null
      : seeds !== null
        ? seeds.lead
        : repair !== undefined
          ? {
              value: `${Math.floor(repair.progressPercent)}%`,
              of: t("next.integrity.stage.repair"),
              left,
            }
          : { value: `${Math.floor(percent)}%`, of: size, left },
    cause,
    reason: finished
      ? null
      : torrent === null
        ? shareWait(t, job)
        : (transferNote(t, torrent) ?? null),
    bar:
      finished || !isTorrent
        ? null
        : seeds !== null
          ? seeds.bar === null
            ? null
            : { percent: seeds.bar, color: state.color }
          : { percent, color: state.color },
    // A job that ended well has nothing left to follow.
    work: finished && cause === null ? [] : work,
    facts:
      torrent !== null && !finished
        ? torrentFacts(t, torrent, formatWhen(job.createdAt), routeName)
        : finished
          ? finishedFacts()
          : runningFacts(),
    location: seeding ? torrent.savePath : finished ? outputDir : null,
    actions,
  };

  function healthFact(): TvFact {
    return {
      id: "health",
      label: t("next.networking.egress.health"),
      value: `${(job.health / 10).toFixed(1)}%`,
      color:
        HEALTH_COLOR[
          healthTone(
            job.health,
            criticalHealthMilli(job.totalBytes, job.optionalRecoveryBytes),
          )
        ],
    };
  }

  function runningFacts(): TvFact[] {
    if (repair !== undefined) {
      return [
        {
          id: "size",
          label: t("table.size"),
          value: formatSize(job.totalBytes),
        },
        healthFact(),
        {
          id: "damaged",
          label: t("next.job.damaged"),
          value: formatSize(job.failedBytes),
          color: job.failedBytes > 0 ? WV.warn : undefined,
        },
        {
          id: "recovery",
          label: t("next.job.recovery"),
          value: formatSize(job.optionalRecoveryDownloadedBytes),
          of: t("next.completed.ofTotal", {
            total: formatSize(job.optionalRecoveryBytes),
          }),
        },
      ];
    }
    return [
      {
        id: "speed",
        label: t("next.networking.speed.speed"),
        value: phase?.rateBps ? formatRate(phase.rateBps) : EM_DASH,
      },
      ...(usenet ? [healthFact()] : []),
      {
        id: "category",
        label: t("table.category"),
        value: job.category || t("next.categories.uncategorised"),
      },
      {
        id: "added",
        label: t("next.i2p.nameAdd"),
        value: formatWhen(job.createdAt),
      },
    ];
  }

  function finishedFacts(): TvFact[] {
    const sets = summary?.recovery?.flatMap((entry) => entry.sets) ?? [];
    const sum = (of: (set: (typeof sets)[number]) => number) =>
      formatCount(sets.reduce((total, set) => total + of(set), 0));
    const damaged = sets.reduce((total, set) => total + set.damagedSlices, 0);
    const missing = summary?.post?.missingArticles ?? null;
    return [
      {
        id: "size",
        label: t("table.size"),
        value: formatSize(job.totalBytes),
      },
      {
        id: "finished",
        label: t("next.scriptRuns.finished"),
        value: formatWhen(completedAt),
      },
      ...(cause === null
        ? [
            {
              id: "took",
              label: t("next.job.took"),
              value: elapsedMs === null ? EM_DASH : formatSpan(elapsedMs),
            },
            {
              id: "average",
              label: t("next.integrity.average"),
              value:
                downloadMs !== null && downloadMs > 0
                  ? formatRate(job.downloadedBytes / (downloadMs / 1000))
                  : EM_DASH,
            },
          ]
        : []),
      ...(usenet ? [healthFact()] : []),
      ...(usenet && cause === null
        ? [
            {
              id: "repair",
              label: t("next.integrity.repaired"),
              value: t(repaired ? "next.common.yes" : "next.common.no"),
            },
          ]
        : []),
      ...(cause !== null && missing !== null
        ? [
            {
              id: "missing",
              label: t("next.job.missingArticles"),
              value: formatCount(missing),
              color: missing > 0 ? WV.error : undefined,
            },
          ]
        : []),
      ...(cause !== null && sets.length > 0
        ? [
            {
              id: "damaged-blocks",
              label: t("next.job.damagedBlocks"),
              value: formatCount(damaged),
              color: damaged > 0 ? WV.error : undefined,
            },
            {
              id: "recovery-blocks",
              label: t("next.job.recoveryBlocks"),
              value: sum((set) => set.blocksReachable),
            },
          ]
        : []),
      ...(cause === null
        ? [
            {
              id: "category",
              label: t("table.category"),
              value: job.category || t("next.categories.uncategorised"),
            },
            {
              id: "files",
              label: t("next.common.files"),
              value: formatCount(fileCount),
            },
          ]
        : []),
    ];
  }
}
