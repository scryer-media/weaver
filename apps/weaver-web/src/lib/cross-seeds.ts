// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { statusI18nKey } from "./status-tokens.ts";
import { torrentStateLabelKey, type TorrentState } from "./torrents.ts";

/** How closely a torrent's files must be named as those it is cross-seeded from. */
export type CrossSeedMatch = "STRICT" | "FLEXIBLE" | "PARTIAL";

const CROSS_SEED_MATCHES: { value: CrossSeedMatch; label: string }[] = [
  { value: "STRICT", label: "next.crossSeed.match.STRICT" },
  { value: "FLEXIBLE", label: "next.crossSeed.match.FLEXIBLE" },
  { value: "PARTIAL", label: "next.crossSeed.match.PARTIAL" },
];

export const crossSeedMatchOptions = (t: Translate) =>
  CROSS_SEED_MATCHES.map((match) => ({ ...match, label: t(match.label) }));

/** Where the files of a cross-seed that lacks none are. */
export type CrossSeedPlacement = "LINK" | "IN_PLACE";

const CROSS_SEED_PLACEMENTS: { value: CrossSeedPlacement; label: string }[] = [
  { value: "LINK", label: "next.crossSeed.placement.LINK" },
  { value: "IN_PLACE", label: "next.crossSeed.link.IN_PLACE" },
];

export const crossSeedPlacementOptions = (t: Translate) =>
  CROSS_SEED_PLACEMENTS.map((place) => ({ ...place, label: t(place.label) }));

/** What asked for a cross-seed. */
export type CrossSeedOrigin = "OPERATOR" | "FEED" | "INDEXER" | "ANNOUNCE";

const ORIGIN_LABELS: Record<CrossSeedOrigin, string> = {
  OPERATOR: "next.backup.triggerManual",
  FEED: "next.rss.feed",
  INDEXER: "next.crossSeed.indexer",
  ANNOUNCE: "next.crossSeed.announce",
};

export const crossSeedOriginKey = (origin: CrossSeedOrigin): string =>
  ORIGIN_LABELS[origin];

/** How a cross-seed's files were made from its source's. */
export type CrossSeedLink = "CLONED" | "HARD_LINKED" | "COPIED" | "IN_PLACE";

const LINK_LABELS: Record<CrossSeedLink, string> = {
  CLONED: "next.crossSeed.link.CLONED",
  HARD_LINKED: "next.crossSeed.link.HARD_LINKED",
  COPIED: "next.crossSeed.link.COPIED",
  IN_PLACE: "next.crossSeed.link.IN_PLACE",
};

export const crossSeedLinkKey = (link: CrossSeedLink): string =>
  LINK_LABELS[link];

/** One torrent made from another, as its source lists it. */
export interface CrossSeedRow {
  id: number;
  name: string;
  state: TorrentState;
  trackers: { url: string }[];
}

/** The label key of a state in a source's list, as the queue names it. */
export const crossSeedStateKey = (state: TorrentState): string =>
  torrentStateLabelKey(state) ??
  (state === "STOPPED" ? "next.quota.stopped" : statusI18nKey(state));

export interface CrossSeedPage {
  items: CrossSeedRow[];
  nextCursor: string | null;
  totalCount: number;
}

/** What came of an item a cross-seed was asked for. */
export type SnatchDecision =
  | "ADDED"
  | "ADDED_PARTLY"
  | "ADDED_WAITING"
  | "ALREADY_HELD"
  | "NO_SIZE_ALIKE"
  | "NOTHING_ALIKE"
  | "NO_MATCH"
  | "TOO_MUCH_MISSING"
  | "NOT_PROVEN"
  | "NOT_PLACED"
  | "SHARED_PIECE"
  | "PATH_TAKEN"
  | "NOT_ADMITTED"
  | "FETCH_FAILED"
  | "NOT_A_TORRENT"
  | "TOO_LARGE"
  | "NO_SIZE"
  | "EXPIRED"
  | "UNKNOWN";

const DECISION_LABELS: Record<SnatchDecision, string> = {
  ADDED: "next.crossSeed.decision.ADDED",
  ADDED_PARTLY: "next.crossSeed.decision.ADDED_PARTLY",
  ADDED_WAITING: "next.crossSeed.decision.ADDED_WAITING",
  ALREADY_HELD: "next.crossSeed.decision.ALREADY_HELD",
  NO_SIZE_ALIKE: "next.crossSeed.decision.NO_SIZE_ALIKE",
  NOTHING_ALIKE: "next.crossSeed.decision.NOTHING_ALIKE",
  NO_MATCH: "next.crossSeed.decision.NO_MATCH",
  TOO_MUCH_MISSING: "next.crossSeed.decision.TOO_MUCH_MISSING",
  NOT_PROVEN: "next.crossSeed.decision.NOT_PROVEN",
  NOT_PLACED: "next.crossSeed.decision.NOT_PLACED",
  SHARED_PIECE: "next.crossSeed.decision.SHARED_PIECE",
  PATH_TAKEN: "next.crossSeed.decision.PATH_TAKEN",
  NOT_ADMITTED: "next.crossSeed.decision.NOT_ADMITTED",
  FETCH_FAILED: "next.crossSeed.decision.FETCH_FAILED",
  NOT_A_TORRENT: "next.crossSeed.decision.NOT_A_TORRENT",
  TOO_LARGE: "next.crossSeed.decision.TOO_LARGE",
  NO_SIZE: "next.crossSeed.decision.NO_SIZE",
  EXPIRED: "next.crossSeed.decision.EXPIRED",
  UNKNOWN: "next.networking.state.unknown",
};

export const snatchDecisionKey = (decision: SnatchDecision): string =>
  DECISION_LABELS[decision];

/** How far the fetch of an item's .torrent is. */
export type SnatchState =
  "FETCHING" | "FETCHED" | "FAILED" | "GAVE_UP" | "SKIPPED" | "UNKNOWN";

const STATE_LABELS: Record<SnatchState, string> = {
  FETCHING: "next.crossSeed.state.FETCHING",
  FETCHED: "next.crossSeed.state.FETCHED",
  FAILED: "status.failed",
  GAVE_UP: "next.download.gaveUp",
  SKIPPED: "next.scriptRuns.status.skipped",
  UNKNOWN: "next.networking.state.unknown",
};

export const snatchStateKey = (state: SnatchState): string =>
  STATE_LABELS[state];

/** An indexer searched for cross-seeds. */
export interface CrossSeedIndexer {
  id: number;
  name: string;
  /** Without its API key, which is never read back. */
  url: string;
  hasApiKey: boolean;
  enabled: boolean;
  /** The Torznab categories searched; none is all of them. */
  categories: number[];
  snoozedUntil: string | null;
  lastSweepAt: string | null;
}

export type CrossSeedIndexerStatus =
  | "OK"
  | "KEY_SEALED"
  | "SNOOZED"
  | "RATE_LIMITED"
  | "NO_ROUTE"
  | "ROUTES_CHANGING"
  | "NAME_UNRESOLVED"
  | "ADDRESS_REFUSED"
  | "TLS_FAILED"
  | "TIMED_OUT"
  | "CONNECTION_FAILED"
  | "BAD_URL"
  | "UNAUTHORIZED"
  | "HTTP_ERROR"
  | "TOO_LARGE"
  | "NOT_TORZNAB"
  | "REFUSED"
  | "NO_SEARCH";

/** What an indexer answered when asked what it offers. */
export interface CrossSeedIndexerTest {
  status: CrossSeedIndexerStatus;
  httpStatus: number | null;
  snoozedUntil: string | null;
}

const INDEXER_STATUS_LABELS: Record<
  Exclude<CrossSeedIndexerStatus, "HTTP_ERROR">,
  string
> = {
  OK: "next.crossSeed.status.OK",
  KEY_SEALED: "next.crossSeed.status.KEY_SEALED",
  SNOOZED: "next.crossSeed.status.RATE_LIMITED",
  RATE_LIMITED: "next.crossSeed.status.RATE_LIMITED",
  NO_ROUTE: "next.crossSeed.reason.NO_NETWORK",
  ROUTES_CHANGING: "next.crossSeed.status.ROUTES_CHANGING",
  NAME_UNRESOLVED: "next.crossSeed.status.NAME_UNRESOLVED",
  ADDRESS_REFUSED: "next.crossSeed.status.ADDRESS_REFUSED",
  TLS_FAILED: "next.crossSeed.status.TLS_FAILED",
  TIMED_OUT: "next.scriptRuns.status.timedOut",
  CONNECTION_FAILED: "next.crossSeed.status.CONNECTION_FAILED",
  BAD_URL: "next.crossSeed.status.BAD_URL",
  UNAUTHORIZED: "next.crossSeed.status.UNAUTHORIZED",
  TOO_LARGE: "next.crossSeed.status.TOO_LARGE",
  NOT_TORZNAB: "next.crossSeed.status.NOT_TORZNAB",
  REFUSED: "next.crossSeed.status.REFUSED",
  NO_SEARCH: "next.crossSeed.status.NO_SEARCH",
};

/** What a test found, and until when the indexer asked to be left alone. */
export function indexerTestText(
  t: Translate,
  formatTime: (at: string) => string,
  said: CrossSeedIndexerTest,
): string {
  const status =
    said.status === "HTTP_ERROR"
      ? `HTTP ${said.httpStatus ?? ""}`.trim()
      : t(INDEXER_STATUS_LABELS[said.status]);
  return said.snoozedUntil === null
    ? status
    : `${status} · ${t("next.crossSeed.snoozedUntil", { time: formatTime(said.snoozedUntil) })}`;
}

/** The category numbers typed, or null when something typed is not one. */
export function categoryNumbers(text: string): number[] | null {
  const typed = text
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
  return typed.every((entry) => /^\d{1,9}$/.test(entry))
    ? typed.map(Number)
    : null;
}

/** An item a cross-seed was asked for, as the activity page lists it. */
export interface CrossSeedSnatch {
  state: SnatchState;
  /** Null until it is known. */
  decision: SnatchDecision | null;
  at: string;
  origin: CrossSeedOrigin | null;
  attempts: number;
}

export interface CrossSeedSnatchPage {
  items: CrossSeedSnatch[];
  nextCursor: string | null;
}

export type CrossSeedRefusalCode =
  | "ALREADY_HELD"
  | "TORRENTS_OFF"
  | "INVALID"
  | "NOT_ADMITTED"
  | "NOTHING_ALIKE"
  | "NOT_ALL_SEEN"
  | "NO_MATCH"
  | "NOT_PROVEN"
  | "NOT_PLACED";

const CODE_LABELS: Record<CrossSeedRefusalCode, string> = {
  ALREADY_HELD: "next.crossSeed.decision.ALREADY_HELD",
  TORRENTS_OFF: "next.crossSeed.torrentsOff",
  INVALID: "next.crossSeed.decision.NOT_A_TORRENT",
  NOT_ADMITTED: "next.crossSeed.decision.NOT_ADMITTED",
  NOTHING_ALIKE: "next.crossSeed.decision.NOTHING_ALIKE",
  NOT_ALL_SEEN: "next.crossSeed.notAllSeen",
  NO_MATCH: "next.crossSeed.decision.NO_MATCH",
  NOT_PROVEN: "next.crossSeed.decision.NOT_PROVEN",
  NOT_PLACED: "next.crossSeed.decision.NOT_PLACED",
};

/** Why, for each code; the first four say no more than their code does. */
const REASON_LABELS = {
  ALREADY_HELD: null,
  TORRENTS_OFF: null,
  NOT_A_TORRENT: null,
  NO_FILE_ALIKE: null,
  FILES_BEING_INDEXED: "next.crossSeed.reason.FILES_BEING_INDEXED",
  TORRENT_UNREAD: "next.crossSeed.reason.TORRENT_UNREAD",
  EXECUTABLE_FILE: "next.crossSeed.reason.EXECUTABLE_FILE",
  UNNAMED: "next.crossSeed.reason.UNNAMED",
  BEING_REMOVED: "next.crossSeed.reason.BEING_REMOVED",
  FILES_BEING_REMOVED: "next.crossSeed.reason.FILES_BEING_REMOVED",
  HELD_BY_OTHER_HASH: "next.crossSeed.reason.HELD_BY_OTHER_HASH",
  NO_NETWORK: "next.crossSeed.reason.NO_NETWORK",
  FOLDER_NOT_ALLOWED: "next.crossSeed.reason.FOLDER_NOT_ALLOWED",
  FILE_UNMATCHED: "next.crossSeed.reason.FILE_UNMATCHED",
  SAME_TORRENT: "next.crossSeed.reason.SAME_TORRENT",
  NO_FILES: "next.crossSeed.reason.NO_FILES",
  NOTHING_PAIRED: "next.crossSeed.reason.NOTHING_PAIRED",
  TOO_MUCH_MISSING: "next.crossSeed.decision.TOO_MUCH_MISSING",
  SOURCE_UNCHECKED: "next.crossSeed.reason.SOURCE_UNCHECKED",
  SOURCE_INCOMPLETE: "next.crossSeed.reason.SOURCE_INCOMPLETE",
  SOURCE_NOT_RESTORED: "next.crossSeed.reason.SOURCE_NOT_RESTORED",
  PIECE_MISMATCH: "next.crossSeed.reason.PIECE_MISMATCH",
  FILE_HASH_MISMATCH: "next.crossSeed.reason.FILE_HASH_MISMATCH",
  CANNOT_PROVE: "next.crossSeed.reason.CANNOT_PROVE",
  SOURCE_FILE_MISSING: "next.crossSeed.reason.SOURCE_FILE_MISSING",
  SOURCE_FILE_TRUNCATED: "next.crossSeed.reason.SOURCE_FILE_TRUNCATED",
  SOURCE_FILE_OUTSIDE: "next.crossSeed.reason.SOURCE_FILE_OUTSIDE",
  SOURCE_FILES_CLOSED: "next.crossSeed.reason.SOURCE_FILES_CLOSED",
  READ_STOPPED: "next.crossSeed.reason.READ_STOPPED",
  READ_FAILED: "next.crossSeed.reason.READ_FAILED",
  DESTINATION_EXISTS: "next.crossSeed.reason.DESTINATION_EXISTS",
  DESTINATION_UNREAD: "next.crossSeed.reason.DESTINATION_UNREAD",
  FOLDER_NOT_MADE: "next.crossSeed.reason.FOLDER_NOT_MADE",
  LINKS_NOT_SUPPORTED: "next.crossSeed.reason.LINKS_NOT_SUPPORTED",
  SOURCE_FILE_CHANGED: "next.crossSeed.reason.SOURCE_FILE_CHANGED",
  PATH_NOT_USABLE: "next.crossSeed.reason.PATH_NOT_USABLE",
  PATH_TAKEN: "next.crossSeed.decision.PATH_TAKEN",
  FILE_NOT_LINKED: "next.crossSeed.reason.FILE_NOT_LINKED",
  SHARED_PIECE: "next.crossSeed.decision.SHARED_PIECE",
} as const satisfies Record<string, string | null>;

export type CrossSeedRefusalReason = keyof typeof REASON_LABELS;

export interface CrossSeedRefusal {
  code: CrossSeedRefusalCode;
  reason: CrossSeedRefusalReason;
  /** The torrent it names, if any. */
  torrentId: number | null;
  /** What of its content that torrent lacks, when it is refused for that. */
  missingBytes: number | null;
  contentBytes: number | null;
}

/** A refusal in words: its code, its reason and the torrent it names. */
export function crossSeedRefusalText(
  t: Translate,
  formatSize: (bytes: number) => string,
  refusal: CrossSeedRefusal,
): string {
  const reason = REASON_LABELS[refusal.reason];
  return [
    t(CODE_LABELS[refusal.code]),
    reason === null ? null : t(reason),
    refusal.missingBytes === null || refusal.contentBytes === null
      ? null
      : `${formatSize(refusal.missingBytes)} / ${formatSize(refusal.contentBytes)}`,
    refusal.torrentId === null ? null : `#${refusal.torrentId}`,
  ]
    .filter((part) => part !== null)
    .join(" · ");
}

/** What a cross-seed does first once it is added. */
export type CrossSeedStart = "SEEDS" | "DOWNLOADS" | "WAITS";

const START_LABELS: Record<CrossSeedStart, string | null> = {
  SEEDS: null,
  DOWNLOADS: "next.crossSeed.downloads",
  WAITS: "next.crossSeed.waits",
};

export interface CrossSeedAdded {
  sourceId: number;
  start: CrossSeedStart;
  bytesLeft: number;
}

/** A cross-seed added, in words: of which torrent, and what is left of it. */
export function crossSeedAddedText(
  t: Translate,
  formatSize: (bytes: number) => string,
  added: CrossSeedAdded,
): string {
  const text = t("next.crossSeed.added", { id: added.sourceId });
  const start = START_LABELS[added.start];
  return start === null
    ? text
    : `${text} · ${t(start, { size: formatSize(added.bytesLeft) })}`;
}

/** What `submitCrossSeed` answers: one of the four is set. */
export interface CrossSeedAnswer {
  added: CrossSeedAdded | null;
  trackersAdded: { id: number; count: number } | null;
  trackersLeftOut: { id: number; leftOut: number } | null;
  refusal: CrossSeedRefusal | null;
}
