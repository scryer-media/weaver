// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import {
  codedSentence,
  refusalCodeOf,
  refusalMessage,
  type FailedRequest,
} from "../../lib/refusal.ts";
import { toBase64 } from "../../lib/utils.ts";
import type { Interests } from "./first-run-steps.ts";
import { formatRate } from "./format.ts";
import type { Weekday } from "./schedule-options.ts";
import {
  pairProblemKey,
  type PairSide,
  type PathPair,
} from "./torrent-import.ts";

/** Another client's config file, as the daemon reads it and as the setup keeps it. */

export type ImportClient = "SABNZBD" | "NZBGET" | "QBITTORRENT";

export type ImportSection =
  | "SERVERS"
  | "FOLDERS"
  | "CATEGORIES"
  | "LIMITS"
  | "SCHEDULES"
  | "SCRIPTS"
  | "TORRENT_SETTINGS";

export type ImportFolderState =
  "USABLE" | "MISSING" | "NOT_A_FOLDER" | "ALREADY_SET";

export type ImportFolderKind = "COMPLETE" | "INCOMPLETE" | "SCRIPTS" | "WATCH";

export type ImportScriptState =
  "FOUND" | "MISSING" | "NOT_VALID" | "AMBIGUOUS" | "ALREADY_ADDED";

export type ImportScheduleAction =
  | "PAUSE_DOWNLOAD"
  | "RESUME_DOWNLOAD"
  | "PAUSE_POST_PROCESSING"
  | "RESUME_POST_PROCESSING"
  | "DOWNLOAD_LIMIT"
  | "UPLOAD_LIMIT"
  | "SERVER_ON"
  | "SERVER_OFF"
  | "PAUSE_ALL"
  | "RESUME_ALL"
  | "SCAN_WATCH_FOLDER"
  | "FETCH_FEEDS"
  | "RUN_SCRIPT"
  | "PAUSE_WATCH_FOLDER"
  | "RESUME_WATCH_FOLDER"
  | "QUOTA_ON"
  | "QUOTA_OFF"
  | "REMOVE_FAILED"
  | "REMOVE_COMPLETED";

export type ImportScheduleState =
  | "CAN_ADD"
  | "ALREADY_SAVED"
  | "NO_WEAVER_ACTION"
  | "SERVER_NOT_SAVED"
  | "SCRIPT_MISSING"
  | "SCRIPT_NOT_VALID"
  | "SCRIPT_AMBIGUOUS";

export type ImportSkipReason =
  | "QUEUE_OR_HISTORY"
  | "OWN_INTERFACE"
  | "RSS"
  | "SCHEDULE"
  | "NOTIFICATION"
  | "NO_PLAN_FIELD"
  | "NO_MATCHING_TRIGGER"
  | "INCOMPLETE"
  | "IGNORED_BY_CLIENT"
  | "NOT_A_SETTING"
  | "UNKNOWN_KEY"
  | "UNSUPPORTED_VALUE"
  | "EXTERNAL_COMMAND"
  | "NO_WEAVER_SETTING";

export type ImportTorrentSetting =
  | "LISTEN_PORT"
  | "RATIO_LIMIT"
  | "SEEDING_MINUTES_LIMIT"
  | "INACTIVE_SEEDING_MINUTES_LIMIT"
  | "LIMIT_ACTION"
  | "LIMIT_MATCH"
  | "TEMP_PATH"
  | "MAX_CONNECTIONS"
  | "MAX_UPLOADS"
  | "DHT"
  | "PEX"
  | "LSD"
  | "ENCRYPTION";

/** Why the daemon refuses a file. The sentence for each is at its `refusalKey`. */
export const CLIENT_CONFIG_ERROR_CODES = [
  "CLIENT_CONFIG_TOO_LARGE",
  "CLIENT_CONFIG_NOT_RECOGNISED",
  "CLIENT_CONFIG_WRONG_CLIENT",
  "CLIENT_CONFIG_INVALID",
  "CLIENT_CONFIG_PATH_MAP_INVALID",
] as const;

export type ClientConfigErrorCode = (typeof CLIENT_CONFIG_ERROR_CODES)[number];

/** What is wrong with a file refused with `CLIENT_CONFIG_INVALID`. */
export const CONFIG_INVALID_REASONS = [
  "NOT_BASE64",
  "NOT_UTF8",
  "LINE_TOO_LONG",
  "NEWER_VERSION",
  "MALFORMED",
  "SECTION_TOO_DEEP",
  "NAME_TOO_LONG",
  "TOO_MANY_KEYS",
  "EXPANSION_TOO_LARGE",
  "CATEGORIES_NOT_JSON",
  "TOO_MANY_SERVERS",
  "TOO_MANY_CATEGORIES",
  "TOO_MANY_SCRIPTS",
  "TOO_MANY_SCRIPT_OPTIONS",
  "TOO_MANY_SCHEDULES",
] as const;

export type ConfigInvalidReason = (typeof CONFIG_INVALID_REASONS)[number];

/** Why one item of a section was not saved. */
export const IMPORT_REFUSAL_CODES = [
  "SERVER_NOT_VALID",
  "FOLDER_MISSING",
  "NOT_A_FOLDER",
  "FOLDER_UNREADABLE",
  "ONE_SCRIPTS_FOLDER",
  "FOLDER_ALREADY_SET",
  "CATEGORY_NAME_INVALID",
  "SCRIPT_MISSING",
  "SCRIPT_NOT_VALID",
  "SCRIPT_AMBIGUOUS",
  "QUEUE_EVENT_NOT_NAMED",
  "ONE_TRIGGER_PER_JOB",
  "LISTEN_PORT_PINNED",
  "NO_WEAVER_ACTION",
  "SERVER_NOT_SAVED",
] as const;

export type ImportRefusalCode = (typeof IMPORT_REFUSAL_CODES)[number];

export interface ImportScript {
  fileName: string;
  state: ImportScriptState;
}

export interface ImportSchedule {
  /** None is every day. */
  days: Weekday[];
  time: string;
  enabled: boolean;
  action: ImportScheduleAction;
  /** What a limit action sets; null lifts it. */
  limitBytesPerSec: number | null;
  /** The server a server action names. */
  serverName: string | null;
  /** The script a script action runs. */
  scriptName: string | null;
  state: ImportScheduleState;
}

export interface ClientConfigPreview {
  client: ImportClient;
  servers: { host: string; port: number; alreadySaved: boolean }[];
  folders: {
    kind: ImportFolderKind;
    path: string;
    /** Where the path mapping puts it on this server; null when no pair is for it. */
    mappedPath: string | null;
    state: ImportFolderState;
  }[];
  categories: {
    name: string;
    folder: string | null;
    mappedFolder: string | null;
    folderState: ImportFolderState | null;
    alreadySaved: boolean;
  }[];
  limits: {
    downloadBytesPerSecond: number | null;
    uploadBytesPerSecond: number | null;
  };
  schedules: ImportSchedule[];
  scripts: ImportScript[];
  torrentSettings: {
    setting: ImportTorrentSetting;
    value: string;
    /** Where the path mapping puts a value that is a folder. */
    mappedPath: string | null;
  }[];
  skipped: { reason: ImportSkipReason; count: number }[];
}

export interface ImportRefusal {
  name: string;
  code: ImportRefusalCode;
  /** How many scripts have the name, under `SCRIPT_AMBIGUOUS`. */
  candidates: number | null;
}

export interface SectionOutcome {
  section: ImportSection;
  applied: number;
  alreadySaved: number;
  refused: ImportRefusal[];
}

export interface ClientConfigInput {
  client?: ImportClient;
  configBase64: string;
  categoriesBase64?: string;
  pathMap?: readonly PathPair[];
}

/** A picked file. Its content can hold passwords: it stays in memory and is never logged. */
export interface HeldFile {
  name: string;
  base64: string;
}

/** The upload the setup holds until it ends, with what the daemon said of it. */
export interface HeldImport {
  config: HeldFile;
  categories: HeldFile | null;
  /** Where the client's folders are on this server, as `preview` was asked with. */
  pathMap: readonly PathPair[];
  preview: ClientConfigPreview;
  /** The sections taken out of the import; every other one is in it. */
  unchecked: readonly ImportSection[];
  outcomes: readonly SectionOutcome[];
}

/** The daemon refuses a larger config or categories file. */
export const CONFIG_FILE_MAX = 4 * 1024 * 1024;

export type FileRead =
  | { kind: "read"; file: HeldFile }
  | { kind: "refused"; code: ClientConfigErrorCode }
  | { kind: "unreadable" };

export async function readConfigFile(
  file: Pick<File, "name" | "size" | "arrayBuffer">,
): Promise<FileRead> {
  if (file.size > CONFIG_FILE_MAX) {
    return { kind: "refused", code: "CLIENT_CONFIG_TOO_LARGE" };
  }
  try {
    const bytes = new Uint8Array(await file.arrayBuffer());
    return { kind: "read", file: { name: file.name, base64: toBase64(bytes) } };
  } catch {
    return { kind: "unreadable" };
  }
}

export function clientConfigInput(
  config: HeldFile,
  categories: HeldFile | null,
  client?: ImportClient,
  pathMap: readonly PathPair[] = [],
): ClientConfigInput {
  return {
    ...(client === undefined ? null : { client }),
    configBase64: config.base64,
    ...(categories === null ? null : { categoriesBase64: categories.base64 }),
    ...(pathMap.length === 0 ? null : { pathMap }),
  };
}

/** The sections in the order the setup lists them. */
export const IMPORT_SECTIONS = [
  "SERVERS",
  "FOLDERS",
  "CATEGORIES",
  "LIMITS",
  "SCHEDULES",
  "SCRIPTS",
  "TORRENT_SETTINGS",
] as const satisfies readonly ImportSection[];

/** A value this build has no name for shows as the daemon sent it. */
function unnamed(value: never): string {
  return String(value);
}

export function sectionHasItems(
  preview: ClientConfigPreview,
  section: ImportSection,
): boolean {
  switch (section) {
    case "SERVERS":
      return preview.servers.length > 0;
    case "FOLDERS":
      return preview.folders.length > 0;
    case "CATEGORIES":
      return preview.categories.length > 0;
    case "LIMITS":
      return (
        preview.limits.downloadBytesPerSecond !== null ||
        preview.limits.uploadBytesPerSecond !== null
      );
    case "SCHEDULES":
      return preview.schedules.length > 0;
    case "SCRIPTS":
      return preview.scripts.length > 0;
    case "TORRENT_SETTINGS":
      return preview.torrentSettings.length > 0;
  }
}

/** Whether the import step can apply the section: the scripts wait for their own step. */
export function sectionSelectable(
  preview: ClientConfigPreview,
  section: ImportSection,
): boolean {
  switch (section) {
    case "SCRIPTS":
      return false;
    case "FOLDERS":
      return preview.folders.some((folder) => folder.state === "USABLE");
    case "SCHEDULES":
      return preview.schedules.some(({ state }) => state === "CAN_ADD");
    case "SERVERS":
    case "CATEGORIES":
    case "LIMITS":
    case "TORRENT_SETTINGS":
      return sectionHasItems(preview, section);
  }
}

/** The import step's places for a config file: one to an interest, and one file to each. */
export type ImportSlot = keyof Interests;

/** What each slot holds. */
export type HeldImports = Record<ImportSlot, HeldImport | null>;

export const NO_IMPORTS: HeldImports = { usenet: null, torrents: null };

/** Where qBittorrent's settings put finished torrents. */
export interface SavePaths {
  defaultSavePath: string | null;
  categories: { name: string; savePath: string | null }[];
}

/** The save paths a qBittorrent config holds; null for another client's. */
export function savePathsOf(preview: ClientConfigPreview): SavePaths | null {
  switch (preview.client) {
    case "QBITTORRENT":
      return {
        defaultSavePath:
          preview.folders.find(({ kind }) => kind === "COMPLETE")?.path ?? null,
        categories: preview.categories.map(({ name, folder }) => ({
          name,
          savePath: folder,
        })),
      };
    case "SABNZBD":
    case "NZBGET":
      return null;
  }
}

/** The save paths of the config the torrents' slot holds, if it holds one. */
export const heldSavePaths = ({ torrents }: HeldImports): SavePaths | null =>
  torrents === null ? null : savePathsOf(torrents.preview);

/** The path mapping of the torrents' slot, for the torrents of the same client. */
export const heldPathMap = ({ torrents }: HeldImports): readonly PathPair[] =>
  torrents?.pathMap ?? [];

/** Whether both lists map the same way. */
export const samePairs = (
  a: readonly PathPair[],
  b: readonly PathPair[],
): boolean =>
  a.length === b.length &&
  a.every(
    ({ from, to }, index) => from === b[index]!.from && to === b[index]!.to,
  );

/** What is said of a pair the daemon would refuse, whichever client the slot takes. */
export function pathMapProblemKey(side: PairSide): string {
  switch (side) {
    case "FROM":
      return "next.firstRun.import.pathMapFrom";
    case "TO":
      return pairProblemKey(side);
  }
}

/** A folder's lines: where it is on this server, and under it as the config has it when that is elsewhere. */
export function folderLines(
  written: string,
  mapped: string | null,
): { path: string; written: string | null } {
  return mapped === null
    ? { path: written, written: null }
    : { path: mapped, written };
}

/** Tells a pick's `categories.json` from its `qBittorrent.conf`. */
export function pickedConfig<T extends Pick<File, "name">>(
  files: readonly T[],
): { config: T | null; categories: T | null } {
  const isCategories = ({ name }: T) => /\.json$/i.test(name);
  return {
    config: files.find((file) => !isCategories(file)) ?? null,
    categories: files.find(isCategories) ?? null,
  };
}

/** The slots of the interests that are on, in the order the setup lists them. */
export function shownSlots(interests: Interests): ImportSlot[] {
  return (["usenet", "torrents"] as const).filter((slot) => interests[slot]);
}

/** The held imports once the interests change: a slot that is gone lets go of its file. */
export function heldForInterests(
  held: HeldImports,
  interests: Interests,
): HeldImports {
  return {
    usenet: interests.usenet ? held.usenet : null,
    torrents: interests.torrents ? held.torrents : null,
  };
}

/** The slot that takes this client's config file. */
export function clientSlot(client: ImportClient): ImportSlot {
  switch (client) {
    case "SABNZBD":
    case "NZBGET":
      return "usenet";
    case "QBITTORRENT":
      return "torrents";
  }
}

export type SlotTake =
  | { kind: "held"; held: HeldImport }
  | { kind: "refused"; code: ClientConfigErrorCode };

/** What a slot makes of a file once the daemon has read it: a new import, or a refusal of another slot's client. */
export function takeConfig(
  slot: ImportSlot,
  config: HeldFile,
  preview: ClientConfigPreview,
  pathMap: readonly PathPair[] = [],
): SlotTake {
  return clientSlot(preview.client) === slot
    ? {
        kind: "held",
        held: {
          config,
          categories: null,
          pathMap,
          preview,
          unchecked: [],
          outcomes: [],
        },
      }
    : { kind: "refused", code: "CLIENT_CONFIG_WRONG_CLIENT" };
}

/** What a slot holds after a pick: only a file it took replaces what was there. */
export function heldAfterPick(
  held: HeldImport | null,
  take: SlotTake | null,
): HeldImport | null {
  return take?.kind === "held" ? take.held : held;
}

/** The slot to read again once `applied` has saved: the other one, when it holds a file. */
export function slotToReread(
  applied: ImportSlot,
  held: HeldImports,
): ImportSlot | null {
  const other = applied === "usenet" ? "torrents" : "usenet";
  return held[other] === null ? null : other;
}

/** Whether a slot's import has the section; most belong to both slots. */
export function sectionOffered(
  section: ImportSection,
  slot: ImportSlot,
): boolean {
  switch (section) {
    case "SERVERS":
      return slot === "usenet";
    case "TORRENT_SETTINGS":
      return slot === "torrents";
    case "FOLDERS":
    case "CATEGORIES":
    case "LIMITS":
    case "SCHEDULES":
    case "SCRIPTS":
      return true;
  }
}

const CLIENT_FILES: readonly { client: ImportClient; name: string }[] = [
  { client: "SABNZBD", name: "sabnzbd.ini" },
  { client: "NZBGET", name: "nzbget.conf" },
  { client: "QBITTORRENT", name: "qBittorrent.conf" },
];

/** The config files a slot takes: their names, and what the file picker lets through. */
export function offeredFiles(slot: ImportSlot): {
  names: string[];
  accept: string;
} {
  const names = CLIENT_FILES.filter(
    ({ client }) => clientSlot(client) === slot,
  ).map(({ name }) => name);
  const extensions = new Set(
    names.map((name) => name.slice(name.lastIndexOf("."))),
  );
  return { names, accept: [...extensions, "text/plain"].join(",") };
}

/** The `sections` the import step sends. */
export function selectedSections(
  { preview, unchecked }: Pick<HeldImport, "preview" | "unchecked">,
  slot: ImportSlot,
): ImportSection[] {
  return IMPORT_SECTIONS.filter(
    (section) =>
      sectionOffered(section, slot) &&
      sectionSelectable(preview, section) &&
      !unchecked.includes(section),
  );
}

/** The held import after an apply: what was sent is unchecked, and its outcome replaces an earlier one. */
export function withOutcomes(
  held: HeldImport,
  outcomes: readonly SectionOutcome[],
): HeldImport {
  const answered = outcomes.map((outcome) => outcome.section);
  return {
    ...held,
    unchecked: [...new Set([...held.unchecked, ...answered])],
    outcomes: [
      ...held.outcomes.filter((outcome) => !answered.includes(outcome.section)),
      ...outcomes,
    ],
  };
}

/* ------------------------------------------------------------------ labels */

export function sectionLabelKey(section: ImportSection): string {
  switch (section) {
    case "SERVERS":
      return "next.providers.servers";
    case "FOLDERS":
      return "next.firstRun.stepFolders";
    case "CATEGORIES":
      return "next.firstRun.categories.title";
    case "LIMITS":
      return "next.firstRun.import.limits";
    case "SCHEDULES":
      return "next.settings.panel.schedules";
    case "SCRIPTS":
      return "next.settings.panel.scripts";
    case "TORRENT_SETTINGS":
      return "next.firstRun.import.torrentSettings";
    default:
      return unnamed(section);
  }
}

export function folderKindLabelKey(kind: ImportFolderKind): string {
  switch (kind) {
    case "COMPLETE":
      return "next.general.completeDir";
    case "INCOMPLETE":
      return "next.general.workingDir";
    case "SCRIPTS":
      return "next.postProcessing.directory";
    case "WATCH":
      return "next.settings.panel.watchFolder";
    default:
      return unnamed(kind);
  }
}

/** The mark on a folder, or null for one that can be used. */
export function folderStateLabelKey(state: ImportFolderState): string | null {
  switch (state) {
    case "USABLE":
      return null;
    case "MISSING":
      return "next.download.missing";
    case "NOT_A_FOLDER":
      return "next.firstRun.import.notAFolder";
    case "ALREADY_SET":
      return "next.firstRun.import.alreadySet";
    default:
      return unnamed(state);
  }
}

export function scriptStateLabelKey(state: ImportScriptState): string {
  switch (state) {
    case "FOUND":
      return "next.providers.found";
    case "MISSING":
      return "next.download.missing";
    case "NOT_VALID":
      return "next.firstRun.import.scriptNotValid";
    case "AMBIGUOUS":
      return "next.firstRun.import.scriptAmbiguous";
    case "ALREADY_ADDED":
      return "next.firstRun.import.added";
    default:
      return unnamed(state);
  }
}

export function scheduleActionLabelKey(action: ImportScheduleAction): string {
  switch (action) {
    case "PAUSE_DOWNLOAD":
      return "next.schedules.pause";
    case "RESUME_DOWNLOAD":
      return "next.schedules.resume";
    case "PAUSE_POST_PROCESSING":
      return "next.schedules.pausePost";
    case "RESUME_POST_PROCESSING":
      return "next.schedules.resumePost";
    case "DOWNLOAD_LIMIT":
      return "next.bandwidth.downloadLimit";
    case "UPLOAD_LIMIT":
      return "next.bandwidth.uploadLimit";
    case "SERVER_ON":
      return "next.firstRun.import.schedule.serverOn";
    case "SERVER_OFF":
      return "next.firstRun.import.schedule.serverOff";
    case "PAUSE_ALL":
      return "next.schedules.pauseAll";
    case "RESUME_ALL":
      return "next.firstRun.import.schedule.resumeAll";
    case "SCAN_WATCH_FOLDER":
      return "next.firstRun.import.schedule.scanWatchFolder";
    case "FETCH_FEEDS":
      return "next.firstRun.import.schedule.fetchFeeds";
    case "RUN_SCRIPT":
      return "next.rules.action.RUN_SCRIPT";
    case "PAUSE_WATCH_FOLDER":
      return "next.schedules.pauseWatchFolder";
    case "RESUME_WATCH_FOLDER":
      return "next.schedules.resumeWatchFolder";
    case "QUOTA_ON":
      return "next.schedules.quotaCountOn";
    case "QUOTA_OFF":
      return "next.schedules.quotaCountOff";
    case "REMOVE_FAILED":
      return "next.firstRun.import.schedule.removeFailed";
    case "REMOVE_COMPLETED":
      return "next.firstRun.import.schedule.removeCompleted";
    default:
      return unnamed(action);
  }
}

/** What a schedule's action takes: a limit as a rate, a server's or script's name, or null for nothing. */
export function scheduleDetail(
  t: Translate,
  schedule: Pick<
    ImportSchedule,
    "action" | "limitBytesPerSec" | "serverName" | "scriptName"
  >,
): string | null {
  const { action, limitBytesPerSec, serverName, scriptName } = schedule;
  switch (action) {
    case "DOWNLOAD_LIMIT":
    case "UPLOAD_LIMIT":
      return limitBytesPerSec === null
        ? t("next.networking.unlimited")
        : formatRate(limitBytesPerSec);
    case "SERVER_ON":
    case "SERVER_OFF":
      return serverName;
    case "RUN_SCRIPT":
      return scriptName;
    case "PAUSE_DOWNLOAD":
    case "RESUME_DOWNLOAD":
    case "PAUSE_POST_PROCESSING":
    case "RESUME_POST_PROCESSING":
    case "PAUSE_ALL":
    case "RESUME_ALL":
    case "SCAN_WATCH_FOLDER":
    case "FETCH_FEEDS":
    case "PAUSE_WATCH_FOLDER":
    case "RESUME_WATCH_FOLDER":
    case "QUOTA_ON":
    case "QUOTA_OFF":
    case "REMOVE_FAILED":
    case "REMOVE_COMPLETED":
      return null;
    default:
      unnamed(action);
      return null;
  }
}

/** One line of the schedules: a single one, or 24 that make up every hour of the day. */
export interface ScheduleLine {
  schedule: ImportSchedule;
  /** The minute, as two digits, of a line that runs every hour. */
  everyHourAt: string | null;
}

const HOURS = 24;

/** The minute shared by one row for each hour that are otherwise the same, or null. */
function hourlyMinute(rows: readonly ImportSchedule[]): string | null {
  const alike = ({ time, days, ...rest }: ImportSchedule) =>
    JSON.stringify([
      time.slice(2),
      [...days].sort(),
      rest.enabled,
      rest.action,
      rest.limitBytesPerSec,
      rest.serverName,
      rest.scriptName,
      rest.state,
    ]);
  const [first] = rows;
  if (
    first === undefined ||
    rows.length !== HOURS ||
    !rows.every(({ time }) => /^(?:[01]\d|2[0-3]):[0-5]\d$/.test(time)) ||
    new Set(rows.map(({ time }) => time.slice(0, 2))).size !== HOURS
  ) {
    return null;
  }
  const same = alike(first);
  return rows.every((row) => alike(row) === same) ? first.time.slice(3) : null;
}

/** The schedules in the order sent, with each run of hourly ones as one line. */
export function scheduleLines(
  schedules: readonly ImportSchedule[],
): ScheduleLine[] {
  const lines: ScheduleLine[] = [];
  let at = 0;
  while (at < schedules.length) {
    const everyHourAt = hourlyMinute(schedules.slice(at, at + HOURS));
    lines.push({ schedule: schedules[at]!, everyHourAt });
    at += everyHourAt === null ? 1 : HOURS;
  }
  return lines;
}

/** The mark on a schedule, or null for one that can be added. */
export function scheduleStateMark(
  state: ImportScheduleState,
): { labelKey: string; tone: "ok" | "bad" } | null {
  switch (state) {
    case "CAN_ADD":
      return null;
    case "ALREADY_SAVED":
      return { labelKey: "next.firstRun.import.alreadyAdded", tone: "ok" };
    case "NO_WEAVER_ACTION":
      return {
        labelKey: "next.firstRun.import.schedule.noWeaverAction",
        tone: "bad",
      };
    case "SERVER_NOT_SAVED":
      return {
        labelKey: "next.firstRun.import.schedule.serverNotSaved",
        tone: "bad",
      };
    case "SCRIPT_MISSING":
      return {
        labelKey: "next.firstRun.import.schedule.scriptMissing",
        tone: "bad",
      };
    case "SCRIPT_NOT_VALID":
      return {
        labelKey: "next.firstRun.import.schedule.scriptNotValid",
        tone: "bad",
      };
    case "SCRIPT_AMBIGUOUS":
      return {
        labelKey: "next.firstRun.import.schedule.scriptAmbiguous",
        tone: "bad",
      };
    default:
      return { labelKey: unnamed(state), tone: "bad" };
  }
}

export function skipReasonLabelKey(reason: ImportSkipReason): string {
  switch (reason) {
    case "QUEUE_OR_HISTORY":
      return "next.firstRun.import.skip.queueOrHistory";
    case "OWN_INTERFACE":
      return "next.firstRun.import.skip.ownInterface";
    case "RSS":
      return "next.settings.panel.rss";
    case "SCHEDULE":
      return "next.settings.panel.schedules";
    case "NOTIFICATION":
      return "next.firstRun.import.skip.notification";
    case "NO_PLAN_FIELD":
      return "next.firstRun.import.skip.noPlanField";
    case "NO_MATCHING_TRIGGER":
      return "next.firstRun.import.skip.noMatchingTrigger";
    case "INCOMPLETE":
      return "next.firstRun.import.skip.incomplete";
    case "IGNORED_BY_CLIENT":
      return "next.firstRun.import.skip.ignoredByClient";
    case "NOT_A_SETTING":
      return "next.firstRun.import.skip.notASetting";
    case "UNKNOWN_KEY":
      return "next.firstRun.import.skip.unknownKey";
    case "UNSUPPORTED_VALUE":
      return "next.firstRun.import.skip.unsupportedValue";
    case "EXTERNAL_COMMAND":
      return "next.firstRun.import.skip.externalCommand";
    case "NO_WEAVER_SETTING":
      return "next.firstRun.import.skip.noWeaverSetting";
    default:
      return unnamed(reason);
  }
}

export function torrentSettingLabelKey(setting: ImportTorrentSetting): string {
  switch (setting) {
    case "LISTEN_PORT":
      return "next.firstRun.import.setting.listenPort";
    case "RATIO_LIMIT":
      return "next.firstRun.import.setting.ratioLimit";
    case "SEEDING_MINUTES_LIMIT":
      return "next.firstRun.import.setting.seedingLimit";
    case "INACTIVE_SEEDING_MINUTES_LIMIT":
      return "next.firstRun.import.setting.inactiveSeedingLimit";
    case "LIMIT_ACTION":
      return "next.firstRun.import.setting.limitAction";
    case "LIMIT_MATCH":
      return "next.firstRun.import.setting.limitMatch";
    case "TEMP_PATH":
      return "next.torrents.incompleteDir";
    case "MAX_CONNECTIONS":
      return "next.torrents.connectionsLimit";
    case "MAX_UPLOADS":
      return "next.torrents.unchokeSlots";
    case "DHT":
      return "next.torrents.dht";
    case "PEX":
      return "next.torrents.pex";
    case "LSD":
      return "next.torrents.lsd";
    case "ENCRYPTION":
      return "next.torrents.encryption";
    default:
      return unnamed(setting);
  }
}

/** The words a torrent setting's value can be, by the setting; anything else shows as sent. */
type ValueLabels = Readonly<Record<string, string>>;

const SWITCH: ValueLabels = {
  true: "next.common.on",
  false: "next.common.off",
};

const LIMIT: ValueLabels = { unlimited: "next.networking.unlimited" };

const ACTION: ValueLabels = {
  stop: "next.seeding.actionStop",
  remove: "next.seeding.actionRemove",
  "remove with files": "next.seeding.actionRemoveWithData",
  "super seed": "next.seeding.actionSuperSeed",
};

const MATCH: ValueLabels = {
  any: "next.seeding.modeAny",
  all: "next.seeding.modeAll",
};

const ENCRYPTION: ValueLabels = {
  allowed: "next.torrents.encryptionAllowed",
  required: "next.torrents.encryptionAlways",
  disabled: "next.torrents.encryptionOff",
};

/** The setting's words; null for one whose value is a number or a path. */
function valueLabels(setting: ImportTorrentSetting): ValueLabels | null {
  switch (setting) {
    case "RATIO_LIMIT":
    case "SEEDING_MINUTES_LIMIT":
    case "INACTIVE_SEEDING_MINUTES_LIMIT":
      return LIMIT;
    case "LIMIT_ACTION":
      return ACTION;
    case "LIMIT_MATCH":
      return MATCH;
    case "DHT":
    case "PEX":
    case "LSD":
      return SWITCH;
    case "ENCRYPTION":
      return ENCRYPTION;
    case "LISTEN_PORT":
    case "TEMP_PATH":
    case "MAX_CONNECTIONS":
    case "MAX_UPLOADS":
      return null;
    default:
      unnamed(setting);
      return null;
  }
}

export function torrentSettingValue(
  t: Translate,
  setting: ImportTorrentSetting,
  value: string,
): string {
  const labels = valueLabels(setting);
  return labels !== null && Object.hasOwn(labels, value)
    ? t(labels[value]!)
    : value;
}

/** Why an item was refused, or the code itself when this build has no sentence for it. */
export const importRefusalText = (
  t: Translate,
  { code, candidates }: Pick<ImportRefusal, "code" | "candidates">,
) =>
  codedSentence(
    t,
    `next.firstRun.import.refused.${code}`,
    { candidates },
    code,
  );

/** Why the daemon refused the file: for one it cannot read, what is wrong and at which line. */
export function configRefusal(t: Translate, error: FailedRequest): string {
  const sentence = refusalMessage(t, error);
  const { reason, line } = error.graphQLErrors[0]?.extensions ?? {};
  if (
    refusalCodeOf(error) !== "CLIENT_CONFIG_INVALID" ||
    typeof reason !== "string"
  ) {
    return sentence;
  }
  const said = codedSentence(
    t,
    `next.firstRun.import.invalid.${reason}`,
    {},
    sentence,
  );
  return typeof line === "number"
    ? t("next.firstRun.import.atLine", { line, reason: said })
    : said;
}
