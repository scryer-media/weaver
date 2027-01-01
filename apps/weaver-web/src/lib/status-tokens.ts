// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Single source of truth mapping backend job/pipeline statuses to semantic
 * status tokens. Screens resolve a token's colour through `next/data/palette`.
 */

export type StatusToken =
  | "downloading"
  | "queued"
  | "paused"
  | "verifying"
  | "repairing"
  | "extracting"
  | "copying"
  | "completed"
  | "failed";

/** Every state a queue or history item can be in, as the server names it. */
export const QUEUE_ITEM_STATES = [
  "AWAITING_QUEUE_SCRIPTS",
  "QUEUED",
  "DOWNLOADING",
  "FETCHING_REPAIR_DATA",
  "FINALIZING_DOWNLOAD",
  "CHECKING",
  "VERIFYING",
  "REPAIRING",
  "EXTRACTING",
  "FINALIZING",
  "POST_PROCESSING",
  "COMPLETED",
  "FAILED",
  "PAUSED",
  "FETCHING_METADATA",
  "CHECKING_FILES",
  "SEEDING",
  "STALLED",
] as const;

export type QueueItemState = (typeof QUEUE_ITEM_STATES)[number];

/**
 * What a screen labels a job with: an item state, a stage told apart from one
 * (`PROPAGATING`, `MOVING`, `SENDING`), or a status only a timeline or a
 * finished row carries.
 */
export type JobStatus =
  | QueueItemState
  | "PROPAGATING"
  | "QUEUED_REPAIR"
  | "QUEUED_EXTRACT"
  | "MOVING"
  | "SENDING"
  | "COMPLETE"
  | "CANCELLED"
  | "INTERRUPTED";

const STATUS_TO_TOKEN: Record<JobStatus, StatusToken> = {
  QUEUED: "queued",
  PROPAGATING: "queued",
  QUEUED_REPAIR: "queued",
  QUEUED_EXTRACT: "queued",
  DOWNLOADING: "downloading",
  FETCHING_METADATA: "downloading",
  STALLED: "downloading",
  CHECKING_FILES: "verifying",
  FETCHING_REPAIR_DATA: "repairing",
  FINALIZING_DOWNLOAD: "downloading",
  PAUSED: "paused",
  CHECKING: "verifying",
  VERIFYING: "verifying",
  REPAIRING: "repairing",
  EXTRACTING: "extracting",
  POST_PROCESSING: "copying",
  AWAITING_QUEUE_SCRIPTS: "queued",
  MOVING: "copying",
  SENDING: "copying",
  FINALIZING: "copying",
  COMPLETE: "completed",
  COMPLETED: "completed",
  SEEDING: "completed",
  FAILED: "failed",
  CANCELLED: "failed",
  INTERRUPTED: "failed",
};

/** i18n keys for status labels (see `lib/i18n/locales`). */
const STATUS_TO_I18N_KEY: Record<JobStatus, string> = {
  QUEUED: "status.queued",
  PROPAGATING: "status.propagating",
  QUEUED_REPAIR: "status.queued",
  QUEUED_EXTRACT: "status.queued",
  DOWNLOADING: "status.downloading",
  FETCHING_METADATA: "status.fetchingMetadata",
  STALLED: "status.stalled",
  CHECKING_FILES: "status.checkingFiles",
  FETCHING_REPAIR_DATA: "status.fetchingRepairData",
  FINALIZING_DOWNLOAD: "timeline.finalizingDownload",
  PAUSED: "status.paused",
  CHECKING: "status.verifying",
  VERIFYING: "status.verifying",
  REPAIRING: "status.repairing",
  EXTRACTING: "status.extracting",
  POST_PROCESSING: "status.postProcessing",
  AWAITING_QUEUE_SCRIPTS: "status.awaitingQueueScripts",
  MOVING: "status.moving",
  SENDING: "status.sending",
  FINALIZING: "status.finalizing",
  COMPLETE: "status.complete",
  COMPLETED: "status.complete",
  SEEDING: "status.seeding",
  FAILED: "status.failed",
  CANCELLED: "status.cancelled",
  INTERRUPTED: "status.failed",
};

// A stalled torrent is downloading with nothing arriving, so it is not active;
// a seeding one is complete and still uploading, so it is.
const ACTIVE_STATUSES: ReadonlySet<JobStatus> = new Set<JobStatus>([
  "DOWNLOADING",
  "FETCHING_METADATA",
  "CHECKING_FILES",
  "SEEDING",
  "FETCHING_REPAIR_DATA",
  "FINALIZING_DOWNLOAD",
  "CHECKING",
  "VERIFYING",
  "REPAIRING",
  "EXTRACTING",
  "POST_PROCESSING",
  "AWAITING_QUEUE_SCRIPTS",
  "MOVING",
  "SENDING",
  "FINALIZING",
]);

const INDETERMINATE_STATUSES: ReadonlySet<JobStatus> = new Set<JobStatus>([
  "AWAITING_QUEUE_SCRIPTS",
  "CHECKING",
  "CHECKING_FILES",
  "FETCHING_METADATA",
  "FETCHING_REPAIR_DATA",
  "VERIFYING",
  "REPAIRING",
  "QUEUED_REPAIR",
  "QUEUED_EXTRACT",
]);

// A newer server can name a status this page does not know: it reads as queued.
export function statusToken(status: JobStatus | null | undefined): StatusToken {
  return (status && STATUS_TO_TOKEN[status]) || "queued";
}

export function statusI18nKey(status: JobStatus | null | undefined): string {
  return (status && STATUS_TO_I18N_KEY[status]) || "status.queued";
}

export function isActiveStatus(status: JobStatus | null | undefined): boolean {
  return status != null && ACTIVE_STATUSES.has(status);
}

/**
 * How a status should drive the shared progress bar (handoff behavior):
 * - `determinate`: show the percentage fill (downloading, extracting/copying with a %).
 * - `indeterminate`: animated stripe fill, no % (verify/repair/checking).
 * - `empty`: queued — empty track, no fill.
 * - `complete`: full fill.
 */
export type ProgressKind =
  "determinate" | "indeterminate" | "empty" | "complete";

export function progressDisplayKind(
  status: JobStatus | null | undefined,
  progressFraction: number,
): ProgressKind {
  if (status === "COMPLETE" || status === "COMPLETED" || status === "SEEDING")
    return "complete";
  if (status === "QUEUED" || status === "PROPAGATING") return "empty";
  if (status && INDETERMINATE_STATUSES.has(status) && progressFraction <= 0)
    return "indeterminate";
  return "determinate";
}
