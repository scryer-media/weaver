// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { unknownLabel } from "../../i18n/labels.ts";
import type {
  RuleFactName,
  RuleFieldName,
  RuleOutputName,
  RuleTemplateId,
  UnknownName,
} from "./builder-model.ts";

/**
 * What the server's names in a rule read as: its fields, the values they can
 * have, its outputs and its templates. Each list is closed and is the one in
 * `engines/weaver-rules/src/job`. A name is in the API's form; a value is the
 * text a rule compares with.
 */

/** The unit of a value a condition is compared with, written the same everywhere. */
type Unit = "B" | "B/s" | "%" | "‰" | "h" | "s";

interface Label {
  key: string;
  unit?: Unit;
}

export const FIELD_LABELS: Record<RuleFieldName | RuleFactName, Label> = {
  KIND: { key: "next.networking.routes.type" },
  NAME: { key: "next.files.name" },
  CATEGORY: { key: "next.categories.category" },
  TAGS: { key: "next.tags.title" },
  STATE: { key: "next.rules.column.state" },
  PRIVATE: { key: "next.torrent.private" },
  SIZE_BYTES: { key: "next.rss.size", unit: "B" },
  PROGRESS_PERCENT: { key: "next.networking.speed.progress", unit: "%" },
  AGE_HOURS: { key: "next.rules.field.age", unit: "h" },
  RATIO: { key: "next.torrentDash.ratio" },
  UPLOADED_BYTES: { key: "next.torrentDash.uploaded", unit: "B" },
  DOWNLOADED_BYTES: { key: "next.torrentDash.downloaded", unit: "B" },
  RUN_UPLOADED_BYTES: { key: "next.rules.field.runUploaded", unit: "B" },
  RUN_DOWNLOADED_BYTES: { key: "next.rules.field.runDownloaded", unit: "B" },
  WASTED_BYTES: { key: "next.torrent.wasted", unit: "B" },
  HAVE_BYTES: { key: "next.rules.field.have", unit: "B" },
  WANTED_BYTES: { key: "next.rules.field.wanted", unit: "B" },
  REMAINING_BYTES: { key: "next.rules.field.remaining", unit: "B" },
  UPLOAD_BPS: { key: "next.torrent.uploadSpeed", unit: "B/s" },
  DOWNLOAD_BPS: { key: "next.torrent.downloadSpeed", unit: "B/s" },
  UPLOAD_AVG_BPS: { key: "next.job.averageUploadSpeed", unit: "B/s" },
  DOWNLOAD_AVG_BPS: { key: "next.job.averageDownloadSpeed", unit: "B/s" },
  ETA_SECONDS: { key: "next.common.timeLeft", unit: "s" },
  UPLOAD_LIMIT: { key: "next.torrent.uploadLimit", unit: "B/s" },
  DOWNLOAD_LIMIT: { key: "next.torrent.downloadLimit", unit: "B/s" },
  PEERS: { key: "next.torrent.peers" },
  PEERS_SEEDING: { key: "next.rules.field.peersSeeding" },
  PEERS_LEECHING: { key: "next.rules.field.peersLeeching" },
  MAX_PEERS: { key: "next.torrents.maxPeers" },
  SWARM_SEEDS: { key: "next.rules.field.swarmSeeds" },
  SWARM_LEECHERS: { key: "next.rules.field.swarmLeechers" },
  ACTIVE_HOURS: { key: "next.rules.field.active", unit: "h" },
  SEEDING_HOURS: { key: "next.inspector.seedingTime", unit: "h" },
  CONSECUTIVE_SEEDING_HOURS: { key: "next.rules.field.seedingRun", unit: "h" },
  IDLE_HOURS: { key: "next.rules.field.idle", unit: "h" },
  COMPLETED_HOURS: { key: "next.rules.field.completedFor", unit: "h" },
  LAST_SEEN_COMPLETE_HOURS: {
    key: "next.rules.field.lastSeenComplete",
    unit: "h",
  },
  SEEDING_GOAL_MET: { key: "next.status.wait.goal_met" },
  FORCED: { key: "next.torrent.forced" },
  CROSS_SEED: { key: "next.rules.field.crossSeed" },
  SOURCE: { key: "next.networking.speed.source" },
  VERSION: { key: "next.system.version" },
  INFOHASH: { key: "next.rules.field.infohash" },
  ORIGINAL_NAME: { key: "next.rules.field.originalName" },
  COMMENT: { key: "next.torrent.comment" },
  CREATED_BY: { key: "next.torrent.createdBy" },
  TRACKER_HOSTS: { key: "next.rules.field.trackerHosts" },
  TRACKER_STATUSES: { key: "next.rules.field.trackerStatus" },
  TRACKER_RULE: { key: "next.torrents.trackerRule" },
  QUEUE_POSITION: { key: "next.rules.field.queuePosition" },
  PAUSED_BY: { key: "next.rules.field.pausedBy" },
  STORAGE_DIR: { key: "next.torrent.savePath" },
  DISK_FREE_BYTES: { key: "next.rules.field.diskFree", unit: "B" },
  HEALTH: { key: "next.networking.egress.health", unit: "‰" },
  FAILED_BYTES: { key: "next.download.failed", unit: "B" },
  TOTAL_FILES: { key: "next.common.files" },
  COMPLETED_FILES: { key: "next.rules.field.completedFiles" },
  REMAINING_PAR_FILES: { key: "next.rules.field.recoveryLeft" },
  HAS_PASSWORD: { key: "next.rules.field.hasPassword" },
  TOTAL_ARTICLES: { key: "next.download.articles" },
  POSTED_ARTICLES: { key: "next.posting.postedArticles" },
  ACCEPTED_ARTICLES: { key: "next.rules.field.acceptedArticles" },
  FAILED_TRIES: { key: "next.posting.failedTries" },
  REPOSTS: { key: "next.posting.reposts" },
  PROFILE: { key: "next.posting.profile" },
  ERROR_CODE: { key: "next.rules.field.errorCode" },
  CROSS_SEED_SOURCE: { key: "next.crossSeed.source" },
  CROSS_SEED_ORIGIN: { key: "next.rules.field.crossSeedOrigin" },
  CROSS_SEED_PARTIAL: { key: "next.rules.field.crossSeedPartial" },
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

const CROSS_SEED_SOURCE_LABELS: Record<"torrent" | "usenet", Label> = {
  torrent: { key: "next.protocol.torrent" },
  usenet: { key: "next.protocol.usenet" },
};

// The words of `crossSeedOriginKey`, as a rule reads them.
const CROSS_SEED_ORIGIN_LABELS: Record<
  "operator" | "feed" | "search" | "announce",
  Label
> = {
  operator: { key: "next.backup.triggerManual" },
  feed: { key: "next.rss.feed" },
  search: { key: "next.crossSeed.searchSource" },
  announce: { key: "next.crossSeed.announce" },
};

/** The fields whose value is one of a few, each with what they read as. */
export const CHOICE_LABELS = {
  KIND: KIND_LABELS,
  STATE: STATE_LABELS,
  SOURCE: SOURCE_LABELS,
  VERSION: VERSION_LABELS,
  TRACKER_STATUSES: TRACKER_STATUS_LABELS,
  PAUSED_BY: PAUSER_LABELS,
  CROSS_SEED_SOURCE: CROSS_SEED_SOURCE_LABELS,
  CROSS_SEED_ORIGIN: CROSS_SEED_ORIGIN_LABELS,
} satisfies Partial<
  Record<RuleFieldName | RuleFactName, Readonly<Record<string, Label>>>
>;

export const OUTPUT_LABELS: Record<RuleOutputName, Label> = {
  ADD_TAGS: { key: "next.rules.action.ADD_TAG" },
  REMOVE_TAGS: { key: "next.rules.action.REMOVE_TAG" },
  SET_UPLOAD_LIMIT: { key: "next.rules.action.SET_UPLOAD_LIMIT", unit: "B/s" },
  SET_DOWNLOAD_LIMIT: {
    key: "next.rules.action.SET_DOWNLOAD_LIMIT",
    unit: "B/s",
  },
  PAUSE: { key: "next.rules.action.PAUSE" },
  RESUME: { key: "next.rules.action.RESUME" },
  STOP_SEEDING: { key: "next.rules.action.STOP_SEEDING" },
  RUN_SCRIPT: { key: "next.rules.action.RUN_SCRIPT" },
  SEARCH_CROSS_SEEDS: { key: "next.rules.action.SEARCH_CROSS_SEEDS" },
};

export const TEMPLATE_LABELS: Record<RuleTemplateId, Label> = {
  TAG_PRIVATE: { key: "next.rules.template.tag-private" },
  LIMIT_UPLOAD_AFTER_RATIO: {
    key: "next.rules.template.limit-upload-after-ratio",
  },
  STOP_IDLE_SEEDS: { key: "next.rules.template.stop-idle-seeds" },
  PAUSE_STALLED: { key: "next.rules.template.pause-stalled" },
  TAG_FAILED_UPLOADS: { key: "next.rules.template.tag-failed-uploads" },
};

/**
 * Where a name of the server's becomes a label. A stored rule or a newer
 * server can name one this page does not know; that one is told as unknown.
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

type FieldName = RuleFieldName | RuleFactName | UnknownName;

/** What a field a condition reads is called. */
export const fieldLabel = (t: Translate, name: FieldName) =>
  read(t, FIELD_LABELS, name);

const hasChoices = (field: string): field is keyof typeof CHOICE_LABELS =>
  Object.hasOwn(CHOICE_LABELS, field);

/** What one of the values the field `field` can have is called. */
export const choiceLabel = (t: Translate, field: FieldName, choice: string) =>
  read(t, hasChoices(field) ? CHOICE_LABELS[field] : {}, choice);

/** What an output is called. */
export const headLabel = (t: Translate, name: RuleOutputName | UnknownName) =>
  read(t, OUTPUT_LABELS, name);

/** What a template is called. */
export const templateLabel = (t: Translate, id: RuleTemplateId | UnknownName) =>
  read(t, TEMPLATE_LABELS, id);
