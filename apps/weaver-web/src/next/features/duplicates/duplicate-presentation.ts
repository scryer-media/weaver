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
