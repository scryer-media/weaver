// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type {
  CrossSeedLink,
  CrossSeedOrigin,
  CrossSeedSourceKind,
} from "./cross-seeds.ts";
import type { TorrentConsumerKind } from "./networking.ts";
import type { Translate } from "@/lib/context/translate-context";
import type { ResolvedBy } from "./test-via.ts";

/**
 * Whether archives are extracted, where a level may inherit it: null
 * inherits. Option labels are translation keys.
 */
export const UNPACK_CHOICES = [
  { value: "inherit", label: "next.torrents.unpackInherit" },
  { value: "on", label: "next.common.on" },
  { value: "off", label: "next.common.off" },
] as const;

export type UnpackChoice = (typeof UNPACK_CHOICES)[number]["value"];

export const unpackChoice = (unpack: boolean | null): UnpackChoice =>
  unpack === null ? "inherit" : unpack ? "on" : "off";

export const unpackOf = (choice: UnpackChoice): boolean | null =>
  choice === "on" ? true : choice === "off" ? false : null;

/** How a torrent's files are laid out in the folder they go to. */
export type TorrentContentLayout = "ORIGINAL" | "SUBFOLDER" | "NO_SUBFOLDER";

const CONTENT_LAYOUTS: { value: TorrentContentLayout; label: string }[] = [
  { value: "ORIGINAL", label: "next.torrents.layoutOriginal" },
  { value: "SUBFOLDER", label: "next.torrents.layoutSubfolder" },
  { value: "NO_SUBFOLDER", label: "next.torrents.layoutNoSubfolder" },
];

/** The select's value for a layout; null is the level's unset choice. */
export const layoutChoice = (layout: TorrentContentLayout | null): string =>
  layout ?? "";

export const layoutOf = (choice: string): TorrentContentLayout | null =>
  CONTENT_LAYOUTS.find((layout) => layout.value === choice)?.value ?? null;

/** The layout choices, the unset one first under `unsetLabel`. */
export const contentLayoutOptions = (t: Translate, unsetLabel: string) => [
  { value: "", label: t(unsetLabel) },
  ...CONTENT_LAYOUTS.map((layout) => ({
    value: layout.value,
    label: t(layout.label),
  })),
];

/** A torrent's state as the daemon names it. */
export type TorrentState =
  | "QUEUED"
  | "FETCHING_METADATA"
  | "CHECKING_FILES"
  | "DOWNLOADING"
  | "STALLED"
  | "SEEDING"
  | "PAUSED"
  | "STOPPED"
  | "MOVING"
  | "NEEDS_CERTIFICATE"
  | "CHECKING_RESUME_DATA"
  | "FILES_MISSING";

/** A level a torrent takes a setting from. */
export type SettingLevel = "TORRENT" | "TRACKER_RULE" | "CATEGORY" | "GLOBAL";

/** One setting at one level: inherited, off, or set to `value`. */
export interface LeafData<T> {
  state: "INHERIT" | "OFF" | "SET";
  value: T | null;
}

export type SeedingModeData = "ANY" | "ALL";
export type SeedingActionData =
  "STOP" | "REMOVE" | "REMOVE_WITH_DATA" | "SUPER_SEED";
export type SeedTimeCountingData = "CUMULATIVE" | "CONSECUTIVE";

/** Seeding terms at one level, as the daemon sends them. */
export interface SeedingPolicyData {
  ratioGoal: LeafData<number>;
  seedTimeGoalMinutes: LeafData<number>;
  inactiveGoalMinutes: LeafData<number>;
  mode: LeafData<SeedingModeData>;
  action: LeafData<SeedingActionData>;
  seedTimeCounting: LeafData<SeedTimeCountingData>;
}

/** The seeding terms a torrent is held to, and the level each comes from. */
export interface SeedingTermsData {
  ratioGoal: number | null;
  seedTimeGoalMinutes: number | null;
  inactiveGoalMinutes: number | null;
  mode: SeedingModeData;
  action: SeedingActionData;
  seedTimeCounting: SeedTimeCountingData;
  /** Bytes per second; null is none. */
  uploadCap: number | null;
  levels: {
    ratioGoal: SettingLevel;
    seedTimeGoalMinutes: SettingLevel;
    inactiveGoalMinutes: SettingLevel;
    mode: SettingLevel;
    action: SettingLevel;
    seedTimeCounting: SettingLevel;
    uploadCap: SettingLevel;
  };
}

export type TrackerStatus =
  | "NOT_CONTACTED"
  | "WORKING"
  | "NOT_WORKING"
  | "TRACKER_ERROR"
  | "UNREACHABLE"
  | "DISABLED"
  | "UNSUPPORTED";

/** Why the last announce to a tracker on I2P failed, as the router answered it. */
export type TrackerI2pCause =
  | "TRACKER_UNREACHED"
  | "TRACKER_INCOMPATIBLE"
  | "NO_TUNNELS"
  | "NAME_UNKNOWN"
  | "NAME_INVALID"
  | "SESSION_STARTING"
  | "NO_SESSION"
  | "ROUTER_STOPPED"
  | "ROUTER_FAILED"
  | "ROUTER_NEEDS_SOURCES"
  | "ROUTER_NEEDS_DNS"
  | "ROUTER_INVALID_SOURCES"
  | "ROUTER_BOOTSTRAP_FAILED"
  | "ROUTER_UNREADABLE_IDENTITY"
  | "ROUTER_NO_TRANSPORT"
  | "ROUTER_STORAGE"
  | "ROUTER_FULL"
  | "NAMES_FULL"
  | "PORT_IN_USE"
  | "SESSION_SETTINGS"
  | "RANDOM_UNAVAILABLE"
  | "UDP_UNSUPPORTED"
  | "HTTPS_UNSUPPORTED"
  | "DATAGRAM_TOO_LARGE"
  | "SAM_UNREACHABLE"
  | "SAM_ERROR";

/** The dictionary key that words each I2P cause. */
export const trackerI2pCauseKey: Record<TrackerI2pCause, string> = {
  TRACKER_UNREACHED: "next.torrent.trackerI2pCause.trackerUnreached",
  TRACKER_INCOMPATIBLE: "next.torrent.trackerI2pCause.trackerIncompatible",
  NO_TUNNELS: "next.torrent.trackerI2pCause.noTunnels",
  NAME_UNKNOWN: "next.torrent.trackerI2pCause.nameUnknown",
  NAME_INVALID: "next.torrent.trackerI2pCause.nameInvalid",
  SESSION_STARTING: "next.torrent.trackerI2pCause.sessionStarting",
  NO_SESSION: "next.torrent.trackerI2pCause.noSession",
  ROUTER_STOPPED: "next.torrent.trackerI2pCause.routerStopped",
  ROUTER_FAILED: "next.torrent.trackerI2pCause.routerFailed",
  ROUTER_NEEDS_SOURCES: "next.torrent.trackerI2pCause.routerNeedsSources",
  ROUTER_NEEDS_DNS: "next.torrent.trackerI2pCause.routerNeedsDns",
  ROUTER_INVALID_SOURCES: "next.torrent.trackerI2pCause.routerInvalidSources",
  ROUTER_BOOTSTRAP_FAILED: "next.torrent.trackerI2pCause.routerBootstrapFailed",
  ROUTER_UNREADABLE_IDENTITY:
    "next.torrent.trackerI2pCause.routerUnreadableIdentity",
  ROUTER_NO_TRANSPORT: "next.torrent.trackerI2pCause.routerNoTransport",
  ROUTER_STORAGE: "next.torrent.trackerI2pCause.routerStorage",
  ROUTER_FULL: "next.torrent.trackerI2pCause.routerFull",
  NAMES_FULL: "next.torrent.trackerI2pCause.namesFull",
  PORT_IN_USE: "next.torrent.trackerI2pCause.portInUse",
  SESSION_SETTINGS: "next.torrent.trackerI2pCause.sessionSettings",
  RANDOM_UNAVAILABLE: "next.torrent.trackerI2pCause.randomUnavailable",
  UDP_UNSUPPORTED: "next.torrent.trackerI2pCause.udpUnsupported",
  HTTPS_UNSUPPORTED: "next.torrent.trackerI2pCause.httpsUnsupported",
  DATAGRAM_TOO_LARGE: "next.torrent.trackerI2pCause.datagramTooLarge",
  SAM_UNREACHABLE: "next.torrent.trackerI2pCause.samUnreachable",
  SAM_ERROR: "next.torrent.trackerI2pCause.samError",
};

/**
 * What a tracker's row says of its last announce: its I2P cause, worded,
 * else its message. A cause the interface does not word keeps the message.
 */
export function trackerMessage(
  t: Translate,
  tracker: Pick<TorrentTrackerData, "i2pCause" | "message">,
): string | null {
  const key = tracker.i2pCause && trackerI2pCauseKey[tracker.i2pCause];
  return key ? t(key) : tracker.message;
}

/** How eagerly a torrent file is fetched; an ignored file is not fetched. */
export type TorrentFilePriority = "IGNORED" | "NORMAL" | "HIGH" | "MAXIMUM";

export interface TorrentFileData {
  index: number;
  /** Its path under the torrent's folder: the one it was given, else its metainfo's. */
  path: string;
  /** Its path as its metainfo gives it. */
  originalPath: string;
  length: number;
  /** Whether the file is fetched at all: its level is above ignored. */
  selected: boolean;
  priority: TorrentFilePriority;
  /** The share of the file in hand, from 0 to 1. */
  progress: number;
}

/** How a torrent's unpacking came out. */
export type TorrentUnpackResult = "WHOLE" | "PART" | "FAILED" | "REFUSED";

/** A torrent's unpacking, once over: its own line, never the torrent's state. */
export interface TorrentUnpackingData {
  result: TorrentUnpackResult;
  /** Why it is short of whole. */
  reason: string | null;
}

/** A file the unpacking placed beside the torrent's own: no piece of the torrent. */
export interface TorrentUnpackedFileData {
  path: string;
  length: number;
}

/** One page of a torrent's files, in file-index order. */
export interface TorrentFilePageData {
  items: TorrentFileData[];
  /** Every file of the torrent, on this page or not. */
  totalCount: number;
  /** Where the next page starts; null on the last. */
  nextCursor: string | null;
}

/** Who named a tracker: the torrent itself, or the operator who added it. */
export type TrackerSource = "TORRENT" | "OPERATOR";

/** Where the label for who named a tracker lives in the dictionary. */
export const trackerSourceKey = (source: TrackerSource) =>
  `next.torrent.trackerSource.${source}`;

/** Where the label for who resolves a name lives in the dictionary. */
export const resolvedByKey = (by: ResolvedBy) => `next.resolvedBy.${by}`;

export interface TorrentTrackerData {
  tier: number;
  url: string;
  source: TrackerSource;
  /** Who resolves its host; none for an address. */
  resolvedBy: ResolvedBy | null;
  status: TrackerStatus;
  /** An announce to it is in flight. */
  updating: boolean;
  message: string | null;
  /** Why its last announce failed, when the torrent's I2P router answered it. */
  i2pCause: TrackerI2pCause | null;
  seeders: number | null;
  leechers: number | null;
  /** The peers its last answer named. */
  announcedPeers: number | null;
  lastAnnounceAt: string | null;
  nextAnnounceAt: string | null;
}

/** The transport a peer connection runs over. */
export type TorrentPeerConnection = "TCP" | "UTP" | "I2P" | "RTC";

/** One connection to a peer of a torrent. */
export interface TorrentPeerData {
  address: string;
  client: string;
  /** The transport the connection runs over. */
  connection: TorrentPeerConnection;
  /** The share of the torrent's pieces the peer has, from 0 to 1. */
  progress: number;
  downloadBps: number;
  uploadBps: number;
}

/** What the queue reads of a torrent beside its job: enough for the seeding column and the row actions. */
export interface TorrentSummaryData {
  id: number;
  state: TorrentState;
  forced: boolean;
  ratio: number;
  uploadBps: number;
  /** What is left of its seeding goal; null once met or with no goal. */
  seedingGoalLeft: string | null;
  /** Seconds spent complete and seeding, in all. */
  seedingSeconds: number;
  /** Seconds of the current unbroken seeding run. */
  consecutiveSeedingSeconds: number;
  /** The goals in effect, and which seconds the seed-time goal counts. */
  seedingPolicy: Pick<
    SeedingTermsData,
    "ratioGoal" | "seedTimeGoalMinutes" | "seedTimeCounting"
  >;
  /** Whether it is set to super-seed; it does only while it holds every piece. */
  superSeeding: boolean;
  /** When it completed; null until it has. */
  completedAt: string | null;
}

/** How far a seeding torrent is toward each goal it has, in percent; null for a goal it does not have. */
export interface SeedingGoalProgress {
  ratio: number | null;
  seedTime: number | null;
}

/**
 * How far a torrent is toward its ratio and seed-time goals. The seed time
 * counts the seconds its terms count: every second seeded, or those of the
 * current run. A goal of zero is met at once.
 */
export function seedingGoalProgress(
  torrent: TorrentSummaryData,
): SeedingGoalProgress {
  const { ratioGoal, seedTimeGoalMinutes, seedTimeCounting } =
    torrent.seedingPolicy;
  const toward = (have: number, goal: number) =>
    goal <= 0 ? 100 : Math.max(0, Math.min(100, (have / goal) * 100));
  const seeded =
    seedTimeCounting === "CONSECUTIVE"
      ? torrent.consecutiveSeedingSeconds
      : torrent.seedingSeconds;
  return {
    ratio: ratioGoal === null ? null : toward(torrent.ratio, ratioGoal),
    seedTime:
      seedTimeGoalMinutes === null
        ? null
        : toward(seeded, seedTimeGoalMinutes * 60),
  };
}

/**
 * A `torrentRowUpdates` push: every followed torrent with `fullUpdate`, else
 * the torrents that changed or came and the ids of the ones gone.
 */
export interface TorrentChangesData<T> {
  fullUpdate: boolean;
  torrents: T[];
  removedIds: number[];
}

/** The torrents by id once `changes` lands on `held`. */
export function applyTorrentChanges<T extends { id: number }>(
  held: ReadonlyMap<number, T> | undefined,
  changes: TorrentChangesData<T>,
): Map<number, T> {
  const next = new Map(changes.fullUpdate || !held ? [] : held);
  for (const id of changes.removedIds) next.delete(id);
  for (const torrent of changes.torrents) next.set(torrent.id, torrent);
  return next;
}

/** What the server says of why a torrent is in its state. */
export interface TorrentReason {
  /** Why it is in its state, when the server states the reason itself. */
  stateReason: TorrentStatedReason | null;
  /** Why it is in its state in the server's free words: an error, a refusal, a route's cause. */
  stateDetail: string | null;
  /** Why its route holds it, while its state comes from that hold. */
  routeReason: TorrentRouteReason | null;
}

/** A torrent as its detail reads it. */
export interface TorrentData
  extends Omit<TorrentSummaryData, "superSeeding">, TorrentReason {
  /** The name it is shown by: the one it was given, else its metainfo's. */
  name: string;
  /** The name its metainfo gives it. */
  originalName: string;
  /** Null when it has no v1 info hash. */
  infohashV1: string | null;
  infohashV2: string | null;
  category: string | null;
  private: boolean;
  progress: number;
  totalBytes: number;
  haveBytes: number;
  uploadedBytes: number;
  downloadedBytes: number;
  downloadBps: number;
  /** The torrent's own limits in bytes per second; null is unlimited and 0 closed. */
  uploadLimitBps: number | null;
  downloadLimitBps: number | null;
  etaSeconds: number | null;
  connectedPeers: number;
  connectedSeeds: number;
  connectedLeechers: number;
  /** The most peers a torrent connects to. */
  maxPeers: number;
  /** The swarm as its trackers last counted it. */
  swarmSeeds: number | null;
  swarmLeechers: number | null;
  reannounceSeconds: number | null;
  /** Seconds spent running in a session. */
  activeSeconds: number;
  /** Seconds spent complete and seeding, in all. */
  seedingSeconds: number;
  /** Seconds of the current unbroken seeding run. */
  consecutiveSeedingSeconds: number;
  downloadAvgBps: number;
  uploadAvgBps: number;
  wastedBytes: number;
  /** ISO-8601, as every `DateTime` comes. */
  lastSeenCompleteAt: string | null;
  pieceCount: number | null;
  pieceSize: number | null;
  piecesHave: number | null;
  createdBy: string | null;
  metainfoCreatedAt: string | null;
  comment: string | null;
  addedAt: string;
  completedAt: string | null;
  /** The name of its own folder; null for one file, or files in a folder it shares. */
  rootFolder: string | null;
  savePath: string | null;
  /** The torrent's own terms; null when it inherits every one. */
  seedingOverride: SeedingPolicyData | null;
  /** The terms in effect. */
  seedingPolicy: SeedingTermsData;
  /** The name of the tracker rule the torrent is under, when it is. */
  trackerRuleName: string | null;
  /** Whether its archives are extracted. */
  unpack: boolean;
  /** The torrent's own unpack; null inherits. */
  unpackOverride: boolean | null;
  /** How its unpacking came out, once over; null while it runs or with nothing to unpack. */
  unpacking: TorrentUnpackingData | null;
  /** The key of the torrent route it runs on, as `TorrentRoute.key`. */
  routeKey: string | null;
  /** What the networking route it takes belongs to. */
  routeConsumerKind: TorrentConsumerKind;
  /** The category or tracker rule that route belongs to; 0 for the default one. */
  routeConsumerId: number;
  /** Whether its pieces are fetched in order. */
  sequential: boolean;
  /** Whether each file's first and last pieces are fetched first. */
  firstLastPieceFirst: boolean;
  /** The torrent its files were made from; null for one that is no cross-seed. */
  crossSeedOf: number | null;
  crossSeedUsenetJobId: number | null;
  crossSeedOrigin: CrossSeedOrigin | null;
  crossSeedSourceKind: CrossSeedSourceKind | null;
  crossSeedLink: CrossSeedLink | null;
  trackers: TorrentTrackerData[];
}

/** Every folder the files' paths name, each once, in the order first named. */
export function fileFolders(paths: readonly string[]): string[] {
  const folders = new Set<string>();
  for (const path of paths) {
    const parts = path.split("/");
    for (let end = 1; end < parts.length; end++) {
      folders.add(parts.slice(0, end).join("/"));
    }
  }
  return [...folders];
}

/**
 * The label key of a torrent state its job's status does not name: a torrent
 * waiting for a certificate, one starting from what was saved (qBittorrent's
 * "Checking resume data"), or one held because its files were not there
 * (qBittorrent's "Missing Files"). Null for every other state.
 */
export function torrentStateLabelKey(
  state: TorrentState | undefined,
): string | null {
  switch (state) {
    case "NEEDS_CERTIFICATE":
      return "next.torrent.needsCertificate";
    case "CHECKING_RESUME_DATA":
      return "next.torrent.checkingResumeData";
    case "FILES_MISSING":
      return "next.torrent.filesMissing";
    default:
      return null;
  }
}

/**
 * A torrent seeding, or stopped once it was complete, shows its ratio and upload
 * in the queue. One stopped before that, as when torrents are turned off, does not.
 */
export function showsSeeding(
  torrent: Pick<TorrentSummaryData, "state" | "completedAt">,
): boolean {
  return (
    torrent.state === "SEEDING" ||
    (torrent.state === "STOPPED" && torrent.completedAt !== null)
  );
}

/** As much of a failed GraphQL request as a torrent action reads. */
export interface TorrentActionError {
  message: string;
  graphQLErrors: readonly {
    message: string;
    extensions?: Record<string, unknown>;
  }[];
}

/** How a remove went: done, or failed with the daemon's own message. */
export type RemoveOutcome =
  { kind: "removed" } | { kind: "failed"; message: string };

export function removeOutcome(
  error: TorrentActionError | undefined,
): RemoveOutcome {
  if (!error) return { kind: "removed" };
  return {
    kind: "failed",
    message: error.graphQLErrors[0]?.message ?? error.message,
  };
}

/** The daemon's own text for a failed torrent action. */
export function torrentErrorText(error: TorrentActionError): string {
  return error.graphQLErrors[0]?.message ?? error.message;
}

/** What a torrent session shows the trackers and peers it reaches. */
export interface TorrentExposure {
  resolvedBy: ResolvedBy | null;
  /** The address a tracker sees; none until one is known. */
  address: string | null;
  /** The port announced; null when none is. */
  announcedPort: number | null;
  inbound: boolean;
  udpTrackers: boolean;
  dht: boolean;
  utp: boolean;
}

/** An exposure as label and value pairs, in the order the views show them. */
export function exposureValues(
  t: Translate,
  exposure: TorrentExposure,
): { label: string; value: string }[] {
  const yesNo = (on: boolean) => t(on ? "next.common.yes" : "next.common.no");
  return [
    {
      label: t("next.proxies.resolvedBy"),
      value:
        exposure.resolvedBy === null
          ? "\u2014"
          : t(resolvedByKey(exposure.resolvedBy)),
    },
    {
      label: t("next.exposure.address"),
      value: exposure.address ?? t("next.exposure.unknown"),
    },
    {
      label: t("next.exposure.announcedPort"),
      value:
        exposure.announcedPort === null
          ? "\u2014"
          : String(exposure.announcedPort),
    },
    { label: t("next.exposure.inbound"), value: yesNo(exposure.inbound) },
    {
      label: t("next.exposure.udpTrackers"),
      value: yesNo(exposure.udpTrackers),
    },
    { label: t("next.exposure.dht"), value: yesNo(exposure.dht) },
    { label: t("next.exposure.utp"), value: yesNo(exposure.utp) },
  ];
}

/** An exposure on one line. */
export const exposureText = (t: Translate, exposure: TorrentExposure): string =>
  exposureValues(t, exposure)
    .map(({ label, value }) => `${label} ${value}`)
    .join(" \u00b7 ");

export const TORRENT_ROUTE_REASONS = [
  "NOT_ASKED_TO_OPEN",
  "LEG_DOWN",
  "LEG_MISSING",
  "LEG_REVOKED",
  "QUOTA_SILENCED",
  "TORRENTS_DISABLED",
  "TORRENT_ROUTE_LEGS",
  "TORRENT_ROUTE_EXITS",
  "LEG_OPEN_FAILED",
  "STATE_DIRECTORY_FAILED",
  "LISTEN_PORT_UNAVAILABLE",
  "LISTEN_PORT_BIND_FAILED",
  "SESSION_STATE_UNREADABLE",
  "SESSION_BUILD_FAILED",
  "UTP_UNAVAILABLE",
  "BLOCKLIST_FAILED",
  "SESSION_LIMIT",
  "OPENING",
] as const;

export type TorrentRouteReason = (typeof TORRENT_ROUTE_REASONS)[number];

export function routeReasonText(
  t: Translate,
  reason: TorrentRouteReason,
): string {
  return t(
    reason.startsWith("TORRENT_ROUTE_")
      ? `next.refusal.${reason}`
      : `next.torrents.routeReason.${reason}`,
  );
}

/** The reasons the server states a torrent's state with, by name. */
export const TORRENT_STATED_REASONS = [
  "DISK_SPACE",
  "DISK_TOO_SMALL",
  "DISK_FULL",
  "GOAL_MET",
  "HELD_MANUAL",
  "HELD_SCHEDULED",
  "HELD_SPEED_TEST",
  "HELD_WIFI",
  "FETCH_TRACKERS",
  "FETCH_DISCOVERY",
  "FETCH_WAITING",
  "COPY_FAILED",
  "LINKED_FILES",
  "LISTED_FILES",
  "FOLDER_CHANGED",
  "LISTERS_UNKNOWN",
] as const;

export type TorrentStatedReason = (typeof TORRENT_STATED_REASONS)[number];

export function statedReasonText(
  t: Translate,
  reason: TorrentStatedReason,
): string {
  return t(`next.torrents.stated.${reason}`);
}

/**
 * A torrent route's exposure cell: the open session's exposure, or, while it
 * is closed, who resolves its names.
 */
export function routeExposureText(
  t: Translate,
  route: { resolvedBy: ResolvedBy | null; exposure: TorrentExposure | null },
): string {
  if (route.exposure !== null) return exposureText(t, route.exposure);
  return route.resolvedBy === null
    ? "\u2014"
    : `${t("next.proxies.resolvedBy")} ${t(resolvedByKey(route.resolvedBy))}`;
}
