// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useCallback } from "react";
import { useTranslate, type Translate } from "@/lib/context/translate-context";
import { jobFailureText } from "@/lib/smb-shares";
import { statusI18nKey, type JobStatus } from "@/lib/status-tokens";
import type { JobData } from "@/lib/job-types";
import type { DiskVolume } from "@/lib/context/live-data-context";
import { diskDetail } from "./disk-detail";
import { latestPhase } from "./phase-bars";
import {
  diskWaitDetail,
  downloadWaitDetail,
  stageWaitDetail,
} from "./wait-reason";

/**
 * Status vocabulary shared by every screen.
 *
 * Labels come from the shared `status.*` i18n keys, so every screen names
 * weaver's pipeline states the same way.
 */

import type { DownloadGroup } from "./queue-page";

export { downloadGroup, type DownloadGroup } from "./queue-page";

export const DOWNLOAD_GROUP_ORDER: readonly DownloadGroup[] = [
  "active",
  "paused",
  "queued",
  "attention",
];

/** Translation keys for each group's section label. */
export const DOWNLOAD_GROUP_LABEL: Record<DownloadGroup, string> = {
  active: "next.group.active",
  paused: "status.paused",
  queued: "status.queued",
  attention: "next.group.attention",
};

/** Translation keys for each group's section note; the in-progress and queued groups have none. */
export const DOWNLOAD_GROUP_NOTE: Record<DownloadGroup, string | null> = {
  active: null,
  paused: "next.group.note.paused",
  queued: null,
  attention: "next.group.note.attention",
};

export function useStatusLabel(): (status: JobStatus) => string {
  const t = useTranslate();
  return useCallback((status: JobStatus) => t(statusI18nKey(status)), [t]);
}

/**
 * The second line of the inspector's Status field: what the pipeline is doing
 * with this download right now, in weaver's own terms.
 */
export function statusDetail(
  t: Translate,
  job: JobData,
  /** The phase the screen is showing; by default, the one that last reported. */
  phase = latestPhase(job.phaseProgress),
  /** The status the screen labels the job with, which the detail does not repeat. */
  shownStatus = job.status,
  /** The live disk list, whose figures a disk write is shown with. */
  diskVolumes: readonly DiskVolume[] = [],
): string | null {
  const failure = jobFailureText(t, job);
  if (failure) {
    return failure;
  }
  const wait = downloadWaitDetail(t, job);
  if (wait) {
    return (
      diskWaitDetail(
        t,
        job.downloadWait,
        job.diskNeedBytes,
        job.diskFreeBytes,
      ) ?? wait
    );
  }
  if (job.status === "SENDING" && job.waitReason) {
    return stageWaitDetail(t, job.waitReason);
  }
  const disk = diskDetail(t, job, diskVolumes);
  if (disk) {
    return disk;
  }
  if (phase && phase.totalBytes > 0) {
    const percent = `${Math.round(phase.progressPercent)}%`;
    return phase.phase === shownStatus
      ? percent
      : t(`next.status.percentOf.${phase.phase}`, { percent });
  }
  return null;
}

export { diskDetail, diskShort } from "./disk-detail";
export { eventTone, type EventKind } from "./event-tone";
