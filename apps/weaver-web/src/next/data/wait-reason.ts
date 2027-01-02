// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { DownloadWait, JobData, StageWaitReason } from "@/lib/job-types";
import { unknownLabel } from "../i18n/labels.ts";
import { formatSize } from "./format.ts";

/** Why a finished job is not at its SMB share yet, as the daemon names it. */
const SHARE_WAITS = ["SHARE_UNREACHABLE", "SHARE_FULL", "SHARE_BUSY"] as const;

/** What keeps a finished job from its share, in a word; null when nothing does. */
export function shareWait(
  t: Translate,
  job: Pick<JobData, "waitReason">,
): string | null {
  const wait = SHARE_WAITS.find((reason) => reason === job.waitReason);
  return wait === undefined ? null : stageWaitDetail(t, wait);
}

/** What a stage after the download waits for. */
export function stageWaitDetail(t: Translate, reason: StageWaitReason): string {
  switch (reason) {
    case "DISK_SPACE":
      return t("next.status.wait.disk_space");
    case "DISK_TOO_SMALL":
      return t("next.status.wait.disk_too_small");
    case "SHARE_UNREACHABLE":
      return t("next.status.wait.share_unreachable");
    case "SHARE_FULL":
      return t("next.status.wait.share_full");
    case "SHARE_BUSY":
      return t("next.status.wait.share_busy");
    case "REPAIR_CAPACITY":
    case "EXTRACTION_CAPACITY":
    case "POST_PROCESSING_CAPACITY":
      return unknownLabel(t, reason.toLowerCase());
    default:
      // A wait this page does not know, from a newer daemon.
      return unknownLabel(t, String(reason satisfies never).toLowerCase());
  }
}

/** A download's wait, as its row carries it. */
type DownloadWaitFacts = Pick<
  JobData,
  | "downloadWait"
  | "downloadWaitReason"
  | "downloadWaitServers"
  | "downloadWaitDetail"
>;

/** What the inspector says a download is waiting for; null when it waits for nothing. */
export function downloadWaitDetail(
  t: Translate,
  job: DownloadWaitFacts,
): string | null {
  const wait = job.downloadWait;
  if (wait == null) return null;
  switch (wait) {
    case "LOGIN_REFUSED":
      return t("next.status.wait.login_refused", {
        server: (job.downloadWaitServers ?? []).join(", "),
      });
    case "PROPAGATION_DELAY":
      return t("next.status.wait.propagation_delay");
    case "NZB_SLOT":
      return t("next.status.wait.nzb_slot");
    case "DISK_SPACE":
      return t("next.status.wait.disk_space");
    case "DISK_TOO_SMALL":
      return t("next.status.wait.disk_too_small");
    case "BYTE_PRESSURE":
      return t("next.status.wait.byte_pressure");
    case "NO_SERVER":
      return t("next.status.wait.no_server");
    case "CHECKPOINT":
      return t("next.status.wait.checkpoint");
    case "CONNECTIONS_POSTING":
      return t("next.status.wait.connections_posting");
    case "DISK_FULL":
      return t("next.status.wait.disk_full");
    case "GOAL_MET":
      return t("next.status.wait.goal_met");
    case "FETCH_TRACKERS":
      return t("next.status.wait.fetch_trackers");
    case "FETCH_DISCOVERY":
      return t("next.status.wait.fetch_discovery");
    case "FETCH_WAITING":
      return t("next.status.wait.fetch_waiting");
    case "FOLDER_CHANGED":
      return t("next.torrents.stated.FOLDER_CHANGED");
    case "TORRENT_DETAIL":
      return job.downloadWaitDetail ?? null;
    // The daemon words these itself.
    case "RESTORING":
    case "CONNECTION_CAPACITY":
    case "SERVER_QUOTA":
    case "NO_ELIGIBLE_SERVER":
    case "ROUTE_FULL":
    case "LANE_REPLACED":
    case "CONNECTING":
    case "TRANSPORT":
    case "LOGIN_BLOCKED":
    case "SPEED_TEST":
      return job.downloadWaitReason ?? null;
    // This page has no words for these.
    case "PAUSED":
    case "SCHEDULED":
    case "WIFI":
    case "LISTERS_UNKNOWN":
    case "COPY_FAILED":
    case "LINKED_FILES":
    case "LISTED_FILES":
      return unknownLabel(t, wait.toLowerCase());
    default:
      // A wait this page does not know, from a newer daemon.
      return unknownLabel(t, String(wait satisfies never).toLowerCase());
  }
}

/**
 * A job kept from starting by its disk, with what it needs and what the disk
 * leaves: "needs X, Y free", or for a disk too small "needs X, holds Y".
 * Null when the row carries no figures, as for a job a full disk held.
 */
export function diskWaitDetail(
  t: Translate,
  wait: DownloadWait | null | undefined,
  need: number | null | undefined,
  free: number | null | undefined,
): string | null {
  if (need == null) return null;
  if (wait === "DISK_SPACE") {
    return free == null
      ? t("next.status.wait.disk_space_unread", { need: formatSize(need) })
      : t("next.status.wait.disk_space_need", {
          need: formatSize(need),
          free: formatSize(free),
        });
  }
  if (wait === "DISK_TOO_SMALL" && free != null) {
    return t("next.status.wait.disk_too_small_need", {
      need: formatSize(need),
      most: formatSize(free),
    });
  }
  return null;
}
