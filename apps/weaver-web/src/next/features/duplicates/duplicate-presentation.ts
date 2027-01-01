// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

export type DuplicateSubmissionStatus =
  | "ACCEPTED"
  | "WARNED"
  | "PAUSED"
  | "PARKED"
  | "BLOCKED"
  | "IDEMPOTENT_REPLAY"
  | "IDEMPOTENCY_CONFLICT"
  | "FORCE_ACCEPTED";

/** Where a job stands in the duplicate record. */
export type DuplicateLifecycle =
  "RESERVED" | "ACTIVE" | "PARKED" | "SUCCEEDED" | "FAILED" | "CANCELLED";

/** Where a job stands among the others of its name. */
export type SemanticCandidateState =
  "ACTIVE" | "PARKED" | "NONBLOCKING" | "SUPPRESSED";

/** Whether a parked job is taking the place of one that failed. */
export type SemanticPromotionState = "NONE" | "PENDING" | "CLAIMED";

/** What a job of a duplicate group ended by. */
export type SemanticTerminalCause =
  | "SUCCESS"
  | "MISSING_ARTICLES_OR_LOW_HEALTH"
  | "DECODE_OR_CORRUPT_DATA"
  | "REPAIR_FAILURE"
  | "ARCHIVE_OR_UNPACK_FAILURE"
  | "PASSWORD_FAILURE"
  | "DISK_OR_PERMISSION_FAILURE"
  | "SERVER_AUTH_QUOTA_OR_OUTAGE"
  | "SHUTDOWN"
  | "USER_CANCELLED"
  | "UNKNOWN_FAILURE";

/** Whether a submission in `status` stays as it is; nothing asks for it again. */
const DURABLE: Record<DuplicateSubmissionStatus, boolean> = {
  ACCEPTED: true,
  WARNED: true,
  PAUSED: true,
  PARKED: true,
  BLOCKED: false,
  IDEMPOTENT_REPLAY: true,
  IDEMPOTENCY_CONFLICT: false,
  FORCE_ACCEPTED: true,
};

export function submissionStatusIsDurable(
  status: DuplicateSubmissionStatus | null | undefined,
): boolean {
  return status != null && (DURABLE[status] ?? false);
}

export function submissionStatusCanForceRetry(
  status: DuplicateSubmissionStatus | null | undefined,
): boolean {
  return status === "BLOCKED";
}
