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

export function submissionStatusIsDurable(
  status: string | null | undefined,
): boolean {
  return matchesSubmissionStatus(status, [
    "ACCEPTED",
    "WARNED",
    "PAUSED",
    "PARKED",
    "IDEMPOTENT_REPLAY",
    "FORCE_ACCEPTED",
  ]);
}

export function submissionStatusCanForceRetry(
  status: string | null | undefined,
): boolean {
  return matchesSubmissionStatus(status, ["BLOCKED"]);
}

function matchesSubmissionStatus(
  status: string | null | undefined,
  candidates: DuplicateSubmissionStatus[],
): boolean {
  return candidates.includes(status as DuplicateSubmissionStatus);
}
