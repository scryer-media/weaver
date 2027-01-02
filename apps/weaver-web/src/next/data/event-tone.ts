// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * The colour an event takes in a job's log. Three tones only: something went
 * wrong, something finished well, something the engine decided (a retry, a
 * skipped recovery set, an archive given up on). Everything else stays quiet.
 */
type EventTone = "bad" | "good" | "note" | "plain";

const EVENT_TONES = {
  JOB_CREATED: "plain",
  JOB_PAUSED: "note",
  JOB_RESUMED: "note",
  JOB_CANCELLED: "bad",
  JOB_COMPLETED: "good",
  JOB_FAILED: "bad",
  DOWNLOAD_STARTED: "plain",
  DOWNLOAD_FINISHED: "plain",
  DOWNLOAD_PIPELINE_DRAINED: "plain",
  SERVER_ATTEMPT: "plain",
  ARTICLE_DOWNLOADED: "plain",
  ARTICLE_NOT_FOUND: "plain",
  SEGMENT_DECODED: "plain",
  SEGMENT_COMMITTED: "plain",
  FILE_COMPLETE: "good",
  FILE_MISSING: "bad",
  VERIFICATION_STARTED: "plain",
  VERIFICATION_COMPLETE: "good",
  JOB_VERIFICATION_STARTED: "plain",
  JOB_VERIFICATION_COMPLETE: "good",
  REPAIR_STARTED: "note",
  REPAIR_COMPLETE: "good",
  REPAIR_FAILED: "bad",
  EXTRACTION_READY: "plain",
  EXTRACTION_MEMBER_STARTED: "plain",
  EXTRACTION_MEMBER_WAITING_STARTED: "note",
  EXTRACTION_MEMBER_WAITING_FINISHED: "note",
  EXTRACTION_MEMBER_APPEND_STARTED: "plain",
  EXTRACTION_MEMBER_APPEND_FINISHED: "plain",
  EXTRACTION_MEMBER_FINISHED: "plain",
  EXTRACTION_MEMBER_FAILED: "bad",
  EXTRACTION_PROGRESS: "plain",
  EXTRACTION_COMPLETE: "good",
  EXTRACTION_FAILED: "bad",
  ARCHIVE_DEMOTED: "note",
  RECOVERY_SET_UNUSED: "plain",
  SFV_MISMATCH: "plain",
  STAGED_DELIVERY_LEFT: "plain",
  MOVE_TO_COMPLETE_STARTED: "good",
  MOVE_TO_COMPLETE_FINISHED: "good",
  MOVE_TO_COMPLETE_FAILED: "bad",
  SEGMENT_RETRY_SCHEDULED: "note",
  SEGMENT_FAILED_PERMANENT: "bad",
  GLOBAL_PAUSED: "note",
  GLOBAL_RESUMED: "note",
  PHASE_PROGRESS_UPDATED: "plain",
  POST_PROCESSING_SCRIPT: "plain",
  SCRIPT_ERROR: "bad",
  SCRIPT_WARNING: "plain",
  SCRIPT_OUTPUT: "plain",
  SCRIPT_DETAIL: "plain",
  SCRIPT_DEBUG: "plain",
} as const satisfies Record<string, EventTone>;

/** What a job's log entry tells of. */
export type EventKind = keyof typeof EVENT_TONES;

/** An event this page does not know stays quiet. */
export function eventTone(kind: EventKind): EventTone {
  return Object.hasOwn(EVENT_TONES, kind) ? EVENT_TONES[kind] : "plain";
}
