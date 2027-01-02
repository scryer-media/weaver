// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { JobStatus, QueueItemState } from "./status-tokens.ts";
import type { OutputShare, ShareSendFailure } from "./smb-shares.ts";

export interface DeleteOperationData {
  operationId: number;
  state: "QUEUED" | "RUNNING" | "FAILED";
  locked: boolean;
  deleteFiles: boolean;
  errorMessage?: string | null;
  /** Selected where it is read: the job page. */
  action?: "DELETE" | "ARCHIVE";
  archiveOutcome?:
    | "ARCHIVED"
    | "ALREADY_GONE"
    | "NOT_MANAGED"
    | "BUSY"
    | "NOT_FOUND"
    | "FAILED"
    | null;
}

export type JobPhase =
  "DOWNLOADING" | "REPAIRING" | "EXTRACTING" | "MOVING" | "SENDING";

export interface JobPhaseProgressData {
  phase: JobPhase;
  completedBytes: number;
  totalBytes: number;
  progressPercent: number;
  rateBps?: number | null;
  estimatedRemainingMs?: number | null;
  startedAtEpochMs: number;
  updatedAtEpochMs: number;
}

/** How a finished job ended. `status` shows a partial delivery as failed. */
export type JobOutcome = "COMPLETE" | "PARTIAL" | "FAILED";

/** Which part of its delivery a finished job is in. */
export type DeliveryStage = "MOVING" | "SENDING";

/** The levels a job can be queued at. */
export const JOB_PRIORITIES = ["LOW", "NORMAL", "HIGH"] as const;
export type JobPriority = (typeof JOB_PRIORITIES)[number];

/** How a job's content is fetched. */
export type JobProtocol = "NZB" | "TORRENT";

/** What a stage after the download waits for. */
export type StageWaitReason =
  | "REPAIR_CAPACITY"
  | "EXTRACTION_CAPACITY"
  | "POST_PROCESSING_CAPACITY"
  | "DISK_SPACE"
  | "DISK_TOO_SMALL"
  | "SHARE_UNREACHABLE"
  | "SHARE_FULL"
  | "SHARE_BUSY";

/** What a download waits for. */
export type DownloadWait =
  | "RESTORING"
  | "PROPAGATION_DELAY"
  | "NZB_SLOT"
  | "DISK_SPACE"
  | "DISK_TOO_SMALL"
  | "BYTE_PRESSURE"
  | "NO_SERVER"
  | "CHECKPOINT"
  | "CONNECTIONS_POSTING"
  | "CONNECTION_CAPACITY"
  | "SERVER_QUOTA"
  | "NO_ELIGIBLE_SERVER"
  | "ROUTE_FULL"
  | "LANE_REPLACED"
  | "CONNECTING"
  | "TRANSPORT"
  | "LOGIN_BLOCKED"
  | "DISK_FULL"
  | "GOAL_MET"
  | "PAUSED"
  | "SCHEDULED"
  | "SPEED_TEST"
  | "WIFI"
  | "FETCH_TRACKERS"
  | "FETCH_DISCOVERY"
  | "FETCH_WAITING"
  | "LISTERS_UNKNOWN"
  | "COPY_FAILED"
  | "LINKED_FILES"
  | "LISTED_FILES"
  | "FOLDER_CHANGED"
  | "LOGIN_REFUSED"
  | "TORRENT_DETAIL";

export interface JobData {
  id: number;
  name: string;
  /** Absent from an older daemon, which only fetches NZBs. */
  protocol?: JobProtocol;
  displayTitle: string;
  originalTitle: string;
  status: JobStatus;
  /** Moved to the complete folder or sent to a share; queue rows only, null outside a delivery. */
  deliveryStage?: DeliveryStage | null;
  /** What a stage after the download waits for; queue rows only. */
  waitReason?: StageWaitReason | null;
  downloadWait?: DownloadWait | null;
  /** The wait in the daemon's own words, shown where this app has none. */
  downloadWaitReason?: string | null;
  /** With `LOGIN_REFUSED`, the servers refusing the login, as `host:port`. */
  downloadWaitServers?: string[];
  /** With `TORRENT_DETAIL`, what the torrent says it waits for. */
  downloadWaitDetail?: string | null;
  downloadRetryAtEpochMs?: number | null;
  /** While the job waits to start for its disk: the bytes it still has to fetch; queue rows only. */
  diskNeedBytes?: number | null;
  /** The room its disk leaves for them, or for `DISK_TOO_SMALL` the most the disk holds; queue rows only. */
  diskFreeBytes?: number | null;
  /** The slow volume holding the download back, while one does; queue rows only. */
  /**
   * The job's write to its disk while the disk is slow, or while it has
   * nothing left to fetch and bytes still waiting; null otherwise. The
   * figures are the disk's, from every job that writes there.
   */
  diskWrite?: DiskWrite | null;
  progress: number;
  progressPercent?: number | null;
  totalBytes: number;
  downloadedBytes: number;
  optionalRecoveryBytes: number;
  optionalRecoveryDownloadedBytes: number;
  /** Declared bytes still to come, recovery held back until a loss asks left out; queue rows only. */
  remainingBytes?: number;
  /** Declared bytes the download is out to bring; queue rows only. */
  wantedBytes?: number;
  phaseProgress: JobPhaseProgressData[];
  failedBytes: number;
  health: number;
  hasPassword: boolean;
  category: string | null;
  /** The job's tags, in tag order. */
  tags?: string[];
  createdAt?: number | null;
  completedAt?: number | null;
  error?: string | null;
  /** Why its files could not be sent to an SMB share, or null for any other end. */
  failure?: ShareSendFailure | null;
  /** How the job ended, a partial delivery as its own value; selected where it is read: the job page. */
  outcome?: JobOutcome | null;
  /** Failed for a decode window over the memory profile's ceiling; history rows only. */
  failedForMemory?: boolean;
  outputDir?: string | null;
  /** Where on an SMB share the files were sent, or null while they are on this machine; the job page and history rows only. */
  outputShare?: OutputShare | null;
  /** When the entry was archived, or null while it is not; history rows only. */
  archivedAt?: string | number | null;
  metadata: { key: string; value: string }[];
  deleteOperation?: DeleteOperationData | null;
}

export interface GraphqlJobData extends Omit<
  JobData,
  | "status"
  | "progress"
  | "phaseProgress"
  | "createdAt"
  | "completedAt"
  | "metadata"
> {
  status: QueueItemState;
  progress?: number | null;
  progressPercent?: number | null;
  createdAt?: string | number | null;
  completedAt?: string | number | null;
  metadata?: { key: string; value: string }[];
  attributes?: { key: string; value: string }[];
  phaseProgress?: JobPhaseProgressData[] | null;
}

export function normalizeFacadeJobStatus(
  status: QueueItemState,
  deliveryStage?: DeliveryStage | null,
): JobStatus {
  switch (status) {
    case "COMPLETED":
      return "COMPLETE";
    case "FINALIZING":
      return deliveryStage ?? "MOVING";
    case "CHECKING":
      return "VERIFYING";
    default:
      return status;
  }
}

export function normalizeFacadeJobProgress(
  progressPercent?: number | null,
  progress?: number | null,
): number {
  if (typeof progressPercent === "number" && Number.isFinite(progressPercent)) {
    return progressPercent / 100;
  }
  if (typeof progress === "number" && Number.isFinite(progress)) {
    return progress;
  }
  return 0;
}

export function normalizeGraphqlTimestamp(
  value?: string | number | null,
): number | null {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === "string" && value.trim()) {
    const epochMs = Date.parse(value);
    return Number.isFinite(epochMs) ? epochMs : null;
  }
  return null;
}

export function normalizeJobData<T extends GraphqlJobData>(
  job: T,
): Omit<T, "status"> & JobData {
  return {
    ...job,
    status:
      job.downloadWait === "PROPAGATION_DELAY" &&
      (job.status === "QUEUED" || job.status === "DOWNLOADING")
        ? "PROPAGATING"
        : normalizeFacadeJobStatus(job.status, job.deliveryStage),
    progress: normalizeFacadeJobProgress(job.progressPercent, job.progress),
    phaseProgress: job.phaseProgress ?? [],
    createdAt: normalizeGraphqlTimestamp(job.createdAt),
    completedAt: normalizeGraphqlTimestamp(job.completedAt),
    metadata: job.metadata ?? job.attributes ?? [],
  };
}

/** A post's name with its dots as spaces; a torrent's as it is, where a dot can be part of a file's name. */
export function formatJobReleaseName(
  job: Pick<JobData, "protocol" | "name" | "originalTitle" | "displayTitle">,
): string {
  const releaseName = job.originalTitle.trim() || job.name.trim();
  if (!releaseName) {
    return job.displayTitle;
  }
  if (job.protocol === "TORRENT") {
    return releaseName;
  }

  return releaseName.replaceAll(".", " ").replace(/\s+/g, " ").trim();
}

/**
 * A job's write to its destination disk, as the queue rows carry it. The
 * disk's figures come with the live metrics, under the same label.
 */
export interface DiskWrite {
  /** The disk, by the label the live disk list gives it. */
  volume: string;
  /** Downloads keep waiting on the disk. */
  slow: boolean;
  /** Nothing is left to fetch and bytes still wait in memory for the disk. */
  draining: boolean;
}
