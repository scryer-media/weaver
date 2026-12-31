// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { JobData } from "@/lib/job-types";
import { knownLabel } from "../i18n/labels.ts";
import { formatSize } from "./format.ts";

/**
 * A wait reason that carries what it waits on after its code and a colon:
 * `login_refused:<host:port>[, <host:port>...]` names the servers refusing
 * the login that the download waits on.
 */
const LOGIN_REFUSED = "login_refused:";

/** Why a finished job is not at its SMB share yet, as the daemon names it. */
const SHARE_WAITS = ["SHARE_UNREACHABLE", "SHARE_FULL", "SHARE_BUSY"] as const;

/** What keeps a finished job from its share, in a word; null when nothing does. */
export function shareWait(
  t: Translate,
  job: Pick<JobData, "waitReason">,
): string | null {
  const wait = SHARE_WAITS.find((reason) => reason === job.waitReason);
  return wait === undefined ? null : waitReasonDetail(t, wait);
}

const WAIT_LABELS = {
  nzb_slot: "next.status.wait.nzb_slot",
  disk_space: "next.status.wait.disk_space",
  share_unreachable: "next.status.wait.share_unreachable",
  share_full: "next.status.wait.share_full",
  share_busy: "next.status.wait.share_busy",
  disk_too_small: "next.status.wait.disk_too_small",
  disk_full: "next.status.wait.disk_full",
  goal_met: "next.status.wait.goal_met",
  fetch_trackers: "next.status.wait.fetch_trackers",
  fetch_discovery: "next.status.wait.fetch_discovery",
  fetch_waiting: "next.status.wait.fetch_waiting",
  connections_posting: "next.status.wait.connections_posting",
  byte_pressure: "next.status.wait.byte_pressure",
  no_server: "next.status.wait.no_server",
  checkpoint: "next.status.wait.checkpoint",
  propagation_delay: "next.status.wait.propagation_delay",
};

/** What the inspector says a download is waiting for, from its wait reason. */
export function waitReasonDetail(t: Translate, reason: string): string {
  if (reason.startsWith(LOGIN_REFUSED)) {
    return t("next.status.wait.login_refused", {
      server: reason.slice(LOGIN_REFUSED.length),
    });
  }
  // Any other reason is either a code the screen names, or the daemon's own
  // sentence, shown as it came.
  if (!/^[a-z0-9_]+$/i.test(reason)) return reason;
  return knownLabel(t, WAIT_LABELS, reason.toLowerCase());
}

/**
 * A job kept from starting by its disk, with what it needs and what the disk
 * leaves: "needs X, Y free", or for a disk too small "needs X, holds Y".
 * Null when the row carries no figures, as for a job a full disk held.
 */
export function diskWaitDetail(
  t: Translate,
  reason: string,
  need: number | null | undefined,
  free: number | null | undefined,
): string | null {
  if (need == null) return null;
  if (reason === "disk_space") {
    return free == null
      ? t("next.status.wait.disk_space_unread", { need: formatSize(need) })
      : t("next.status.wait.disk_space_need", {
          need: formatSize(need),
          free: formatSize(free),
        });
  }
  if (reason === "disk_too_small" && free != null) {
    return t("next.status.wait.disk_too_small_need", {
      need: formatSize(need),
      most: formatSize(free),
    });
  }
  return null;
}
