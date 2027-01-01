// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  refusalKey,
  refusalMessage,
  type FailedRequest,
  type RefusalCode,
} from "./refusal.ts";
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

/** What asked for a cross-seed. */
export type CrossSeedOrigin = "OPERATOR" | "FEED" | "SEARCH" | "ANNOUNCE";

const ORIGIN_LABELS: Record<CrossSeedOrigin, string> = {
  OPERATOR: "next.backup.triggerManual",
  FEED: "next.rss.feed",
  SEARCH: "next.crossSeed.searchSource",
  ANNOUNCE: "next.crossSeed.announce",
};

export const crossSeedOriginKey = (origin: CrossSeedOrigin): string =>
  ORIGIN_LABELS[origin];

/** What a cross-seed's files were made from. */
export type CrossSeedSourceKind = "TORRENT" | "USENET";

const SOURCE_KIND_LABELS: Record<CrossSeedSourceKind, string> = {
  TORRENT: "next.protocol.torrent",
  USENET: "next.protocol.usenet",
};

export const crossSeedSourceKindKey = (kind: CrossSeedSourceKind): string =>
  SOURCE_KIND_LABELS[kind];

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
export const crossSeedStateKey = (state: TorrentState): string => {
  switch (state) {
    case "NEEDS_CERTIFICATE":
    case "CHECKING_RESUME_DATA":
    case "FILES_MISSING":
      return torrentStateLabelKey(state) ?? "status.queued";
    case "STOPPED":
      return "next.quota.stopped";
    default:
      return statusI18nKey(state);
  }
};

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
  | "WOULD_ADD"
  | "WOULD_ADD_PARTLY"
  | "WOULD_ADD_WAITING"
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
  | "UNREADABLE"
  | "UNKNOWN";

const DECISION_LABELS: Record<SnatchDecision, string> = {
  ADDED: "next.crossSeed.decision.ADDED",
  ADDED_PARTLY: "next.crossSeed.decision.ADDED_PARTLY",
  ADDED_WAITING: "next.crossSeed.decision.ADDED_WAITING",
  WOULD_ADD: "next.crossSeed.decision.WOULD_ADD",
  WOULD_ADD_PARTLY: "next.crossSeed.decision.WOULD_ADD_PARTLY",
  WOULD_ADD_WAITING: "next.crossSeed.decision.WOULD_ADD_WAITING",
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
  UNREADABLE: "next.crossSeed.decision.UNREADABLE",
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

/** How a search source is asked. */
export type CrossSeedSearchMethod = "GET" | "POST";

export const CROSS_SEED_SEARCH_METHODS: readonly CrossSeedSearchMethod[] = [
  "GET",
  "POST",
];

/** A source searched for cross-seeds, as the list shows it. */
export interface CrossSeedSearchSource {
  id: number;
  name: string;
  enabled: boolean;
  method: CrossSeedSearchMethod;
  /** As written: `{key}` stands for the secret, which is never read back. */
  url: string;
  hasSecret: boolean;
  snoozedUntil: string | null;
  lastSweepAt: string | null;
  lastFault: CrossSeedSearchSourceFault | null;
}

/** The last time a source gave no answer. */
export interface CrossSeedSearchSourceFault {
  status: CrossSeedSearchSourceStatus;
  httpStatus: number | null;
  at: string;
}

/** Whether the sources can be asked, on the route saved for it. */
export type CrossSeedSearchRoute = "OPEN" | "NOT_SAVED" | "DOWN";

const ROUTE_LABELS: Record<CrossSeedSearchRoute, string> = {
  OPEN: "next.torrents.routeOpen",
  NOT_SAVED: "next.crossSeed.routeNotSaved",
  DOWN: "next.networking.state.down",
};

export const crossSeedSearchRouteKey = (route: CrossSeedSearchRoute): string =>
  ROUTE_LABELS[route];

/** What of a source's request only its editor reads. */
export interface CrossSeedSearchParts {
  headers: { name: string; value: string }[];
  body: string | null;
}

export type CrossSeedSearchSourceStatus =
  | "OK"
  | "SECRET_SEALED"
  | "SECRET_MISSING"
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
  | "I2P_HOST_OFF_I2P"
  | "OTHER_HOST_ON_I2P"
  | "HTTPS_ON_I2P"
  | "UNAUTHORIZED"
  | "HTTP_ERROR"
  | "TOO_LARGE"
  | "NOT_A_FEED"
  | "REFUSED"
  | "UNREAD"
  | "UNKNOWN";

/** What came of searching a source for one fixed word. */
export interface CrossSeedSearchSourceTest {
  status: CrossSeedSearchSourceStatus;
  /** How many results its feed held; null for no feed. */
  items: number | null;
  httpStatus: number | null;
  snoozedUntil: string | null;
}

const SOURCE_STATUS_LABELS: Record<
  Exclude<CrossSeedSearchSourceStatus, "HTTP_ERROR">,
  string
> = {
  OK: "next.crossSeed.status.OK",
  SECRET_SEALED: "next.crossSeed.status.SECRET_SEALED",
  SECRET_MISSING: "next.crossSeed.status.SECRET_MISSING",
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
  I2P_HOST_OFF_I2P: "next.crossSeed.status.I2P_HOST_OFF_I2P",
  OTHER_HOST_ON_I2P: "next.crossSeed.status.OTHER_HOST_ON_I2P",
  HTTPS_ON_I2P: "next.crossSeed.status.HTTPS_ON_I2P",
  UNAUTHORIZED: "next.crossSeed.status.UNAUTHORIZED",
  TOO_LARGE: "next.crossSeed.status.TOO_LARGE",
  NOT_A_FEED: "next.crossSeed.status.NOT_A_FEED",
  REFUSED: "next.crossSeed.status.REFUSED",
  UNREAD: "next.crossSeed.status.UNREAD",
  UNKNOWN: "next.networking.state.unknown",
};

/** What a request template may hold in braces, for the texts that name one. */
const PLACEHOLDERS = {
  query: "{query}",
  key: "{key}",
  secret: "{secret:…}",
};

const sourceStatusText = (
  t: Translate,
  said: Pick<CrossSeedSearchSourceTest, "status" | "httpStatus">,
): string =>
  said.status === "HTTP_ERROR"
    ? `HTTP ${said.httpStatus ?? ""}`.trim()
    : t(SOURCE_STATUS_LABELS[said.status], PLACEHOLDERS);

/** Why a source last gave no answer, and when. */
export const searchSourceFaultText = (
  t: Translate,
  formatTime: (at: string) => string,
  fault: CrossSeedSearchSourceFault,
): string => `${sourceStatusText(t, fault)} · ${formatTime(fault.at)}`;

/** What a test found, and until when the source asked to be left alone. */
export function searchSourceTestText(
  t: Translate,
  formatTime: (at: string) => string,
  said: CrossSeedSearchSourceTest,
): string {
  return [
    sourceStatusText(t, said),
    said.items === null
      ? null
      : t("next.crossSeed.results", { count: said.items }),
    said.snoozedUntil === null
      ? null
      : t("next.crossSeed.snoozedUntil", {
          time: formatTime(said.snoozedUntil),
        }),
  ]
    .filter((part) => part !== null)
    .join(" · ");
}

/** Why a search source was not saved. */
const SOURCE_REASON_LABELS = {
  NAME_INVALID: "next.crossSeed.sourceReason.NAME_INVALID",
  TOO_MANY_SOURCES: "next.crossSeed.sourceReason.TOO_MANY_SOURCES",
  SECRET_INVALID: "next.crossSeed.sourceReason.SECRET_INVALID",
  SECRET_MISSING: "next.crossSeed.status.SECRET_MISSING",
  SECRET_UNKNOWN: "next.webhooks.template.SECRET_UNKNOWN",
  URL_INVALID: "next.crossSeed.status.BAD_URL",
  URL_HAS_CREDENTIALS: "next.crossSeed.sourceReason.URL_HAS_CREDENTIALS",
  URL_HAS_FRAGMENT: "next.crossSeed.sourceReason.URL_HAS_FRAGMENT",
  PLACEHOLDER_UNKNOWN: "next.crossSeed.sourceReason.PLACEHOLDER_UNKNOWN",
  QUERY_MISSING: "next.crossSeed.sourceReason.QUERY_MISSING",
  TOO_MANY_HEADERS: "next.crossSeed.sourceReason.TOO_MANY_HEADERS",
  HEADER_NAME_INVALID: "next.crossSeed.sourceReason.HEADER_NAME_INVALID",
  HEADER_NAME_REFUSED: "next.webhooks.header.SET_BY_SENDER",
  HEADER_REPEATED: "next.webhooks.header.DUPLICATE",
  HEADER_VALUE_INVALID: "next.crossSeed.sourceReason.HEADER_VALUE_INVALID",
  BODY_WITHOUT_POST: "next.crossSeed.sourceReason.BODY_WITHOUT_POST",
  BODY_TOO_LONG: "next.crossSeed.sourceReason.BODY_TOO_LONG",
  CONTENT_TYPE_MISSING: "next.crossSeed.sourceReason.CONTENT_TYPE_MISSING",
  I2P_HOST_OFF_I2P: "next.crossSeed.status.I2P_HOST_OFF_I2P",
  OTHER_HOST_ON_I2P: "next.crossSeed.status.OTHER_HOST_ON_I2P",
  HTTPS_ON_I2P: "next.crossSeed.status.HTTPS_ON_I2P",
} as const;

export type CrossSeedSearchSourceReason = keyof typeof SOURCE_REASON_LABELS;

const isSourceReason = (value: unknown): value is CrossSeedSearchSourceReason =>
  typeof value === "string" && Object.hasOwn(SOURCE_REASON_LABELS, value);

/** What to show for a source the daemon would not save: its reason, or else its code. */
export function searchSourceRefusalText(
  t: Translate,
  error: FailedRequest,
): string {
  const { reason, name } = error.graphQLErrors[0]?.extensions ?? {};
  if (!isSourceReason(reason)) return refusalMessage(t, error);
  const named = typeof name === "string" ? name : null;
  // Deleted since its name was read, a secret is told without one.
  if (reason === "SECRET_UNKNOWN" && named === null)
    return t(refusalKey("WEBHOOK_SECRET_UNKNOWN" satisfies RefusalCode));
  return t(SOURCE_REASON_LABELS[reason], {
    ...PLACEHOLDERS,
    name: named ?? "",
  });
}

/** An item a cross-seed was asked for, as the activity page lists it. */
export interface CrossSeedSnatch {
  state: SnatchState;
  /** Null until it is known. */
  decision: SnatchDecision | null;
  at: string;
  origin: CrossSeedOrigin | null;
  attempts: number;
  /** When it is looked at or asked for again; null once it is over. */
  nextAttemptAt: string | null;
  /** The torrent made for it, while it is here. */
  madeJobId: number | null;
  /** What that torrent's files were made from. */
  sourceKind: CrossSeedSourceKind | null;
  /** The job they were made from, while it is here. */
  sourceJobId: number | null;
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
  | "NOT_PLACED"
  | "NOT_IN_BUILD"
  | "CROSS_SEEDING_OFF";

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
  NOT_IN_BUILD: "next.crossSeed.notInBuild",
  CROSS_SEEDING_OFF: "next.crossSeed.off",
};

/** Why, for each code; the first six say no more than their code does. */
const REASON_LABELS = {
  ALREADY_HELD: null,
  TORRENTS_OFF: null,
  NOT_A_TORRENT: null,
  NO_FILE_ALIKE: null,
  NOT_IN_BUILD: null,
  CROSS_SEEDING_OFF: null,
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

/** What came of asking for a search at once. */
export type CrossSeedSearchNow =
  | "STARTED"
  | "SEARCH_OFF"
  | "TORRENTS_OFF"
  | "NO_SOURCE"
  | "NOT_SEARCHED_FOR"
  | "NOT_DUE"
  | "NOT_IN_BUILD"
  | "CROSS_SEEDING_OFF";

const SEARCH_NOW_LABELS: Record<CrossSeedSearchNow, string> = {
  STARTED: "next.crossSeed.now.STARTED",
  SEARCH_OFF: "next.crossSeed.now.SEARCH_OFF",
  TORRENTS_OFF: "next.crossSeed.torrentsOff",
  NO_SOURCE: "next.crossSeed.now.NO_SOURCE",
  NOT_SEARCHED_FOR: "next.crossSeed.now.NOT_SEARCHED_FOR",
  NOT_DUE: "next.crossSeed.now.NOT_DUE",
  NOT_IN_BUILD: "next.crossSeed.notInBuild",
  CROSS_SEEDING_OFF: "next.crossSeed.off",
};

export const crossSeedSearchNowKey = (answer: CrossSeedSearchNow): string =>
  SEARCH_NOW_LABELS[answer];

/** What a cross-seed does first once it is added. */
export type CrossSeedStart = "SEEDS" | "CHECKS" | "DOWNLOADS" | "WAITS";

const START_LABELS: Record<CrossSeedStart, string | null> = {
  SEEDS: null,
  CHECKS: "next.crossSeed.checks",
  DOWNLOADS: "next.crossSeed.downloads",
  WAITS: "next.crossSeed.waits",
};

export interface CrossSeedAdded {
  sourceKind: CrossSeedSourceKind;
  sourceId: number;
  start: CrossSeedStart;
  bytesLeft: number;
}

/** A cross-seed added, in words: of which job, and what is left of it. */
export function crossSeedAddedText(
  t: Translate,
  formatSize: (bytes: number) => string,
  added: CrossSeedAdded,
): string {
  return madeOfText(t, formatSize, "next.crossSeed.added", added);
}

/** What a dry run found would be added, in the same words. */
export function crossSeedWouldAddText(
  t: Translate,
  formatSize: (bytes: number) => string,
  would: CrossSeedAdded,
): string {
  return madeOfText(t, formatSize, "next.crossSeed.wouldAdd", would);
}

function madeOfText(
  t: Translate,
  formatSize: (bytes: number) => string,
  said: string,
  added: CrossSeedAdded,
): string {
  const of = t(said, { id: added.sourceId });
  const text =
    added.sourceKind === "USENET"
      ? `${of} · ${t(crossSeedSourceKindKey(added.sourceKind))}`
      : of;
  const start = START_LABELS[added.start];
  return start === null
    ? text
    : `${text} · ${t(start, { size: formatSize(added.bytesLeft) })}`;
}

/** What `submitCrossSeed` answers: one of the five is set. */
export interface CrossSeedAnswer {
  added: CrossSeedAdded | null;
  /** What a dry run would have added. */
  wouldAdd: CrossSeedAdded | null;
  trackersAdded: { id: number; count: number } | null;
  trackersLeftOut: { id: number; leftOut: number } | null;
  refusal: CrossSeedRefusal | null;
}

/** How often each search source is searched, and for what. No setting changes them. */
export interface CrossSeedSearchTimings {
  /** Between two requests to one source. */
  spacingSeconds: number;
  /** The most one sweep of a source searches for. */
  sweepSearchCount: number;
  /** Between the starts of two sweeps of a source. */
  sweepPeriodSeconds: number;
  /** How long what was searched for is not searched for again. */
  searchAgainAfterDays: number;
  /** How long after its first search it is still searched for. */
  searchedForDays: number;
}

const DAY_SECONDS = 86_400;
const HOUR_SECONDS = 3_600;

/** Seconds in the largest of days, hours and seconds they divide into whole. */
function secondsText(t: Translate, seconds: number): string {
  if (seconds > 0 && seconds % DAY_SECONDS === 0)
    return `${seconds / DAY_SECONDS} ${t("next.seeding.days")}`;
  if (seconds > 0 && seconds % HOUR_SECONDS === 0)
    return `${seconds / HOUR_SECONDS} ${t("next.seeding.hours")}`;
  return `${seconds} ${t("next.general.seconds")}`;
}

/** The timings as the rows that show them. */
export function crossSeedTimingRows(
  t: Translate,
  timings: CrossSeedSearchTimings,
): { id: string; label: string; value: string }[] {
  const days = (count: number) => `${count} ${t("next.seeding.days")}`;
  return [
    {
      id: "crossSeedSearchSpacing",
      label: t("next.crossSeed.timing.spacing"),
      value: secondsText(t, timings.spacingSeconds),
    },
    {
      id: "crossSeedSweepCount",
      label: t("next.crossSeed.timing.sweepCount"),
      value: String(timings.sweepSearchCount),
    },
    {
      id: "crossSeedSweepPeriod",
      label: t("next.crossSeed.timing.sweepPeriod"),
      value: secondsText(t, timings.sweepPeriodSeconds),
    },
    {
      id: "crossSeedSearchAgain",
      label: t("next.crossSeed.timing.searchAgain"),
      value: days(timings.searchAgainAfterDays),
    },
    {
      id: "crossSeedSearchedFor",
      label: t("next.crossSeed.timing.searchedFor"),
      value: days(timings.searchedForDays),
    },
  ];
}
