// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { unknownLabel } from "../../i18n/labels.ts";

/**
 * What the server's names in a rule read as: its fields, the values they can
 * have, its outputs and its templates. Each list is closed and is the one in
 * `engines/weaver-rules/src/job`.
 */

/** The unit of a value a condition is compared with, written the same everywhere. */
type Unit = "B" | "B/s" | "%" | "‰" | "h" | "s";

interface Label {
  key: string;
  unit?: Unit;
}

/** What a job is, whatever is known of it. */
export type SubjectField =
  | "kind"
  | "name"
  | "category"
  | "tags"
  | "state"
  | "private"
  | "size_bytes"
  | "progress_percent"
  | "age_hours";

/** What is known of a job. */
export type FactField =
  | "ratio"
  | "uploaded_bytes"
  | "downloaded_bytes"
  | "run_uploaded_bytes"
  | "run_downloaded_bytes"
  | "wasted_bytes"
  | "have_bytes"
  | "wanted_bytes"
  | "remaining_bytes"
  | "upload_bps"
  | "download_bps"
  | "upload_avg_bps"
  | "download_avg_bps"
  | "eta_seconds"
  | "upload_limit"
  | "download_limit"
  | "peers"
  | "peers_seeding"
  | "peers_leeching"
  | "max_peers"
  | "swarm_seeds"
  | "swarm_leechers"
  | "active_hours"
  | "seeding_hours"
  | "consecutive_seeding_hours"
  | "idle_hours"
  | "completed_hours"
  | "last_seen_complete_hours"
  | "seeding_goal_met"
  | "forced"
  | "cross_seed"
  | "source"
  | "version"
  | "infohash"
  | "original_name"
  | "comment"
  | "created_by"
  | "tracker_hosts"
  | "tracker_statuses"
  | "tracker_rule"
  | "queue_position"
  | "paused_by"
  | "storage_dir"
  | "disk_free_bytes"
  | "health"
  | "failed_bytes"
  | "total_files"
  | "completed_files"
  | "remaining_par_files"
  | "has_password"
  | "total_articles"
  | "posted_articles"
  | "accepted_articles"
  | "failed_tries"
  | "reposts"
  | "profile"
  | "error_code";

export type RuleOutputName =
  | "add_tags"
  | "remove_tags"
  | "set_upload_limit"
  | "set_download_limit"
  | "pause"
  | "resume"
  | "stop_seeding"
  | "run_script";

export type RuleTemplateId =
  | "tag-private"
  | "limit-upload-after-ratio"
  | "stop-idle-seeds"
  | "pause-stalled"
  | "tag-failed-uploads";

export const FIELD_LABELS: Record<SubjectField | FactField, Label> = {
  kind: { key: "next.networking.routes.type" },
  name: { key: "next.files.name" },
  category: { key: "next.categories.category" },
  tags: { key: "next.tags.title" },
  state: { key: "next.rules.column.state" },
  private: { key: "next.torrent.private" },
  size_bytes: { key: "next.rss.size", unit: "B" },
  progress_percent: { key: "next.networking.speed.progress", unit: "%" },
  age_hours: { key: "next.rules.field.age", unit: "h" },
  ratio: { key: "next.torrentDash.ratio" },
  uploaded_bytes: { key: "next.torrentDash.uploaded", unit: "B" },
  downloaded_bytes: { key: "next.torrentDash.downloaded", unit: "B" },
  run_uploaded_bytes: { key: "next.rules.field.runUploaded", unit: "B" },
  run_downloaded_bytes: { key: "next.rules.field.runDownloaded", unit: "B" },
  wasted_bytes: { key: "next.torrent.wasted", unit: "B" },
  have_bytes: { key: "next.rules.field.have", unit: "B" },
  wanted_bytes: { key: "next.rules.field.wanted", unit: "B" },
  remaining_bytes: { key: "next.rules.field.remaining", unit: "B" },
  upload_bps: { key: "next.torrent.uploadSpeed", unit: "B/s" },
  download_bps: { key: "next.torrent.downloadSpeed", unit: "B/s" },
  upload_avg_bps: { key: "next.job.averageUploadSpeed", unit: "B/s" },
  download_avg_bps: { key: "next.job.averageDownloadSpeed", unit: "B/s" },
  eta_seconds: { key: "next.common.timeLeft", unit: "s" },
  upload_limit: { key: "next.torrent.uploadLimit", unit: "B/s" },
  download_limit: { key: "next.torrent.downloadLimit", unit: "B/s" },
  peers: { key: "next.torrent.peers" },
  peers_seeding: { key: "next.rules.field.peersSeeding" },
  peers_leeching: { key: "next.rules.field.peersLeeching" },
  max_peers: { key: "next.torrents.maxPeers" },
  swarm_seeds: { key: "next.rules.field.swarmSeeds" },
  swarm_leechers: { key: "next.rules.field.swarmLeechers" },
  active_hours: { key: "next.rules.field.active", unit: "h" },
  seeding_hours: { key: "next.inspector.seedingTime", unit: "h" },
  consecutive_seeding_hours: { key: "next.rules.field.seedingRun", unit: "h" },
  idle_hours: { key: "next.rules.field.idle", unit: "h" },
  completed_hours: { key: "next.rules.field.completedFor", unit: "h" },
  last_seen_complete_hours: {
    key: "next.rules.field.lastSeenComplete",
    unit: "h",
  },
  seeding_goal_met: { key: "next.status.wait.goal_met" },
  forced: { key: "next.torrent.forced" },
  cross_seed: { key: "next.rules.field.crossSeed" },
  source: { key: "next.networking.speed.source" },
  version: { key: "next.system.version" },
  infohash: { key: "next.rules.field.infohash" },
  original_name: { key: "next.rules.field.originalName" },
  comment: { key: "next.torrent.comment" },
  created_by: { key: "next.torrent.createdBy" },
  tracker_hosts: { key: "next.rules.field.trackerHosts" },
  tracker_statuses: { key: "next.rules.field.trackerStatus" },
  tracker_rule: { key: "next.torrents.trackerRule" },
  queue_position: { key: "next.rules.field.queuePosition" },
  paused_by: { key: "next.rules.field.pausedBy" },
  storage_dir: { key: "next.torrent.savePath" },
  disk_free_bytes: { key: "next.rules.field.diskFree", unit: "B" },
  health: { key: "next.networking.egress.health", unit: "‰" },
  failed_bytes: { key: "next.download.failed", unit: "B" },
  total_files: { key: "next.common.files" },
  completed_files: { key: "next.rules.field.completedFiles" },
  remaining_par_files: { key: "next.rules.field.recoveryLeft" },
  has_password: { key: "next.rules.field.hasPassword" },
  total_articles: { key: "next.download.articles" },
  posted_articles: { key: "next.posting.postedArticles" },
  accepted_articles: { key: "next.rules.field.acceptedArticles" },
  failed_tries: { key: "next.posting.failedTries" },
  reposts: { key: "next.posting.reposts" },
  profile: { key: "next.posting.profile" },
  error_code: { key: "next.rules.field.errorCode" },
};

const KIND_LABELS: Record<
  "torrent" | "usenet" | "usenet_upload" | "torrent_upload",
  Label
> = {
  torrent: { key: "next.protocol.torrent" },
  usenet: { key: "next.protocol.usenet" },
  usenet_upload: { key: "next.rules.choice.kind.usenet_upload" },
  torrent_upload: { key: "next.rules.choice.kind.torrent_upload" },
};

const SOURCE_LABELS: Record<"magnet" | "metainfo", Label> = {
  magnet: { key: "next.analyzer.magnet" },
  metainfo: { key: "next.torrents.trackerRuleHostFile" },
};

const VERSION_LABELS: Record<"v1" | "v2" | "hybrid", Label> = {
  v1: { key: "next.posting.torrentFormat.V1" },
  v2: { key: "next.posting.torrentFormat.V2" },
  hybrid: { key: "next.posting.torrentFormat.HYBRID" },
};

const PAUSER_LABELS: Record<
  "manual" | "scheduled" | "speed_test" | "wifi",
  Label
> = {
  manual: { key: "next.backup.triggerManual" },
  scheduled: { key: "next.schedules.schedule" },
  speed_test: { key: "next.networking.speed.title" },
  wifi: { key: "next.rules.choice.paused_by.wifi" },
};

const TRACKER_STATUS_LABELS: Record<
  | "not_contacted"
  | "working"
  | "not_working"
  | "tracker_error"
  | "unreachable"
  | "disabled"
  | "unsupported",
  Label
> = {
  not_contacted: { key: "next.rules.choice.tracker_statuses.not_contacted" },
  working: { key: "next.rules.choice.tracker_statuses.working" },
  not_working: { key: "next.rules.choice.tracker_statuses.not_working" },
  tracker_error: { key: "next.rules.choice.tracker_statuses.tracker_error" },
  unreachable: { key: "next.rules.choice.tracker_statuses.unreachable" },
  disabled: { key: "next.rules.choice.tracker_statuses.disabled" },
  unsupported: { key: "next.rules.choice.tracker_statuses.unsupported" },
};

const STATE_LABELS: Record<
  | "queued"
  | "checking"
  | "fetching_metadata"
  | "downloading"
  | "stalled"
  | "needs_certificate"
  | "seeding"
  | "paused"
  | "files_missing"
  | "stopped"
  | "moving"
  | "processing"
  | "complete"
  | "partial"
  | "failed"
  | "preparing"
  | "posting"
  | "held"
  | "posted"
  | "cancelled"
  | "created",
  Label
> = {
  queued: { key: "next.rules.choice.state.queued" },
  checking: { key: "next.rules.choice.state.checking" },
  fetching_metadata: { key: "next.rules.choice.state.fetching_metadata" },
  downloading: { key: "next.rules.choice.state.downloading" },
  stalled: { key: "next.rules.choice.state.stalled" },
  needs_certificate: { key: "next.rules.choice.state.needs_certificate" },
  seeding: { key: "next.rules.choice.state.seeding" },
  paused: { key: "next.rules.choice.state.paused" },
  files_missing: { key: "next.rules.choice.state.files_missing" },
  stopped: { key: "next.rules.choice.state.stopped" },
  moving: { key: "next.rules.choice.state.moving" },
  processing: { key: "next.rules.choice.state.processing" },
  complete: { key: "next.rules.choice.state.complete" },
  partial: { key: "next.rules.choice.state.partial" },
  failed: { key: "next.rules.choice.state.failed" },
  preparing: { key: "next.rules.choice.state.preparing" },
  posting: { key: "next.rules.choice.state.posting" },
  held: { key: "next.rules.choice.state.held" },
  posted: { key: "next.rules.choice.state.posted" },
  cancelled: { key: "next.rules.choice.state.cancelled" },
  created: { key: "next.rules.choice.state.created" },
};

/** The fields whose value is one of a few, each with what they read as. */
export const CHOICE_LABELS = {
  kind: KIND_LABELS,
  state: STATE_LABELS,
  source: SOURCE_LABELS,
  version: VERSION_LABELS,
  tracker_statuses: TRACKER_STATUS_LABELS,
  paused_by: PAUSER_LABELS,
} satisfies Partial<
  Record<SubjectField | FactField, Readonly<Record<string, Label>>>
>;

export const OUTPUT_LABELS: Record<RuleOutputName, Label> = {
  add_tags: { key: "next.rules.action.ADD_TAG" },
  remove_tags: { key: "next.rules.action.REMOVE_TAG" },
  set_upload_limit: { key: "next.rules.action.SET_UPLOAD_LIMIT", unit: "B/s" },
  set_download_limit: {
    key: "next.rules.action.SET_DOWNLOAD_LIMIT",
    unit: "B/s",
  },
  pause: { key: "next.rules.action.PAUSE" },
  resume: { key: "next.rules.action.RESUME" },
  stop_seeding: { key: "next.rules.action.STOP_SEEDING" },
  run_script: { key: "next.rules.action.RUN_SCRIPT" },
};

export const TEMPLATE_LABELS: Record<RuleTemplateId, Label> = {
  "tag-private": { key: "next.rules.template.tag-private" },
  "limit-upload-after-ratio": {
    key: "next.rules.template.limit-upload-after-ratio",
  },
  "stop-idle-seeds": { key: "next.rules.template.stop-idle-seeds" },
  "pause-stalled": { key: "next.rules.template.pause-stalled" },
  "tag-failed-uploads": { key: "next.rules.template.tag-failed-uploads" },
};

/**
 * Where a name of the server's becomes a label. A stored rule can name a field
 * the server no longer has; that one is told as unknown.
 */
function read(
  t: Translate,
  labels: Readonly<Record<string, Label>>,
  name: string,
): string {
  if (!Object.hasOwn(labels, name)) {
    return unknownLabel(t, name);
  }
  const { key, unit } = labels[name]!;
  return unit === undefined ? t(key) : `${t(key)} (${unit})`;
}

/** What a field a condition reads is called. */
export const fieldLabel = (t: Translate, name: string) =>
  read(t, FIELD_LABELS, name);

/** What one of the values the field `field` can have is called. */
export const choiceLabel = (t: Translate, field: string, choice: string) =>
  read(
    t,
    Object.hasOwn(CHOICE_LABELS, field)
      ? CHOICE_LABELS[field as keyof typeof CHOICE_LABELS]
      : {},
    choice,
  );

/** What an output is called. */
export const headLabel = (t: Translate, name: string) =>
  read(t, OUTPUT_LABELS, name);

/** What a template is called. */
export const templateLabel = (t: Translate, id: string) =>
  read(t, TEMPLATE_LABELS, id);
