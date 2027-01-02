// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ApiKeyScope } from "@/lib/api-key-link";
import type { Translate } from "@/lib/context/translate-context";
import { formatCount } from "../../data/format.ts";
import { countLabel } from "../../i18n/labels.ts";

/** Where an upload job stands, as the server names it. */
export type UploadJobStatus =
  | "QUEUED"
  | "PREPARING"
  | "POSTING"
  | "CHECKING"
  | "PAUSED"
  | "HELD"
  | "POSTED"
  | "CREATED"
  | "FAILED"
  | "CANCELLED";

/**
 * What the list filters on: a status, or Hashing, a torrent job's Preparing.
 * Preparing alone is a Usenet job's.
 */
/** The address parameter naming the upload job the inspector shows. */
export const UPLOAD_JOB_PARAM = "job";

/** The Uploads list with one job's inspector open. */
export const uploadJobPath = (id: number) =>
  `/upload?${UPLOAD_JOB_PARAM}=${id}`;

export type UploadFilter = UploadJobStatus | "HASHING";

export const UPLOAD_FILTERS: readonly UploadFilter[] = [
  "QUEUED",
  "PREPARING",
  "HASHING",
  "POSTING",
  "CHECKING",
  "PAUSED",
  "HELD",
  "POSTED",
  "CREATED",
  "FAILED",
  "CANCELLED",
];

/** The list query's status and kind for a filter. */
export function uploadFilterQuery(filter: UploadFilter | null): {
  status: UploadJobStatus | null;
  kind: UploadKind | null;
} {
  if (filter === "HASHING") return { status: "PREPARING", kind: "TORRENT" };
  if (filter === "PREPARING") return { status: "PREPARING", kind: "USENET" };
  return { status: filter, kind: null };
}

/** What an upload job makes: a Usenet post or a torrent. */
export type UploadKind = "USENET" | "TORRENT";

/**
 * The label key of a job's status. A torrent job's Preparing is its hashing,
 * and says so.
 */
export function uploadStatusKey(
  kind: UploadKind,
  status: UploadJobStatus,
): string {
  return kind === "TORRENT" && status === "PREPARING"
    ? "next.posting.status.HASHING"
    : `next.posting.status.${status}`;
}

/** How many jobs the list reads at a time. */
export const POSTING_PAGE_SIZE = 50;

/** A job that will not change again on its own. */
export function postingSettled(status: UploadJobStatus): boolean {
  return (
    status === "POSTED" ||
    status === "CREATED" ||
    status === "FAILED" ||
    status === "CANCELLED"
  );
}

/**
 * A job whose status can move without anyone acting on it: waiting for its
 * turn, held until posting or server settings change, or running. A paused
 * job moves only on an action, and a settled one not at all.
 */
export function postingChangesItself(status: UploadJobStatus): boolean {
  return (
    status === "QUEUED" ||
    status === "HELD" ||
    status === "PREPARING" ||
    status === "POSTING" ||
    status === "CHECKING"
  );
}

/** Pause is taken by a job that is waiting, held or running. */
export function postingPausable(status: UploadJobStatus): boolean {
  return (
    status === "QUEUED" ||
    status === "HELD" ||
    status === "PREPARING" ||
    status === "POSTING" ||
    status === "CHECKING"
  );
}

/** Resume is taken by a paused or held job. */
export function postingResumable(status: UploadJobStatus): boolean {
  return status === "PAUSED" || status === "HELD";
}

/** Cancel is taken by any job not settled. */
export function postingCancellable(status: UploadJobStatus): boolean {
  return !postingSettled(status);
}

/** Remove is taken by a job settled, paused, queued or held. */
export function postingRemovable(status: UploadJobStatus): boolean {
  return (
    postingSettled(status) ||
    status === "PAUSED" ||
    status === "QUEUED" ||
    status === "HELD"
  );
}

export type PostingObfuscation = "NONE" | "NAMES" | "FULL";
export type PostingRecovery = "NONE" | "PAR_2" | "PAR_2_AND_PAR_3";
export type PostingPackaging = "DIRECT" | "SEVEN_Z";
export type PostingLayer = "JOB" | "PROFILE" | "DEFAULTS" | "BUILT_IN";

/** One layer of posting settings; a null field is not set by the layer. */
export interface PostingSettingsLayer {
  groups: string[] | null;
  from: string | null;
  domain: string | null;
  obfuscation: PostingObfuscation | null;
  articleBytes: number | null;
  lineLength: number | null;
  check: boolean | null;
  checkDelayMs: number | null;
  recovery: PostingRecovery | null;
  recoveryPercent: number | null;
  packaging: PostingPackaging | null;
  compress: boolean | null;
  laneCount: number | null;
  rejectedRetries: number | null;
  rejectedReposts: number | null;
  checkTries: number | null;
  recheckDelayMs: number | null;
  missingReposts: number | null;
  resends: number | null;
  busyRetryMs: number | null;
}

/** The fields the form offers, in the order it shows them. */
export const POSTING_FIELDS = [
  "groups",
  "from",
  "domain",
  "obfuscation",
  "articleBytes",
  "lineLength",
  "check",
  "checkDelayMs",
  "recovery",
  "recoveryPercent",
  "packaging",
  "compress",
  "laneCount",
] as const satisfies readonly (keyof PostingSettingsLayer)[];

export type PostingField = (typeof POSTING_FIELDS)[number];

/**
 * Every field of a layer: the form's, then the retry and check tunings the
 * form does not offer. A layer is saved whole, so these are read and sent
 * back unchanged, never dropped by a save from the web.
 */
export const LAYER_FIELDS = [
  ...POSTING_FIELDS,
  "rejectedRetries",
  "rejectedReposts",
  "checkTries",
  "recheckDelayMs",
  "missingReposts",
  "resends",
  "busyRetryMs",
] as const satisfies readonly (keyof PostingSettingsLayer)[];

type LayerField = (typeof LAYER_FIELDS)[number];

export const EMPTY_LAYER: PostingSettingsLayer = {
  groups: null,
  from: null,
  domain: null,
  obfuscation: null,
  articleBytes: null,
  lineLength: null,
  check: null,
  checkDelayMs: null,
  recovery: null,
  recoveryPercent: null,
  packaging: null,
  compress: null,
  laneCount: null,
  rejectedRetries: null,
  rejectedReposts: null,
  checkTries: null,
  recheckDelayMs: null,
  missingReposts: null,
  resends: null,
  busyRetryMs: null,
};

/** A layer as read, with any field the read left out taken as not set. */
export function layerOf(
  read: Partial<PostingSettingsLayer> | null | undefined,
): PostingSettingsLayer {
  const layer = { ...EMPTY_LAYER };
  if (!read) return layer;
  for (const field of LAYER_FIELDS) {
    const value = read[field];
    if (value !== undefined && value !== null) {
      (layer as Record<LayerField, unknown>)[field] = value;
    }
  }
  return layer;
}

const set = (value: unknown) =>
  value !== null && !(Array.isArray(value) && value.length === 0);

/**
 * The layer a field's value comes from: the job's own override, else the
 * profile it names, else the saved defaults, else Weaver's built-in value.
 */
export function fieldLayer(
  field: PostingField,
  job: PostingSettingsLayer,
  profile: PostingSettingsLayer | null,
  defaults: PostingSettingsLayer | null,
): PostingLayer {
  if (set(job[field])) return "JOB";
  if (profile && set(profile[field])) return "PROFILE";
  if (defaults && set(defaults[field])) return "DEFAULTS";
  return "BUILT_IN";
}

/** The value a field takes from the layers under the job's own, null when only the built-in value holds. */
export function inheritedValue<F extends PostingField>(
  field: F,
  profile: PostingSettingsLayer | null,
  defaults: PostingSettingsLayer | null,
): PostingSettingsLayer[F] | null {
  if (profile && set(profile[field])) return profile[field];
  if (defaults && set(defaults[field])) return defaults[field];
  return null;
}

/** A layer as the settings input takes it: only the fields it sets. */
export function layerInput(
  layer: PostingSettingsLayer,
): Partial<PostingSettingsLayer> {
  const input: Partial<PostingSettingsLayer> = {};
  for (const field of LAYER_FIELDS) {
    const value = layer[field];
    if (set(value)) {
      (input as Record<LayerField, unknown>)[field] = value;
    }
  }
  return input;
}

/** Newsgroups as typed: comma or space separated, blanks dropped. */
export function parseGroups(text: string): string[] {
  return text
    .split(/[\s,]+/)
    .map((group) => group.trim())
    .filter((group) => group.length > 0);
}

/** A new 7z job's archive password as the form holds it. */
export interface ArchivePasswordDraft {
  /** Made by the server, not typed. */
  generate: boolean;
  text: string;
  /** Written in the NZB's head. */
  inNzb: boolean;
}

/** The longest archive password the server takes, in characters. */
export const MAX_ARCHIVE_PASSWORD = 128;

/** A new job as the form holds it. */
export interface PostingJobDraft {
  name: string;
  inputs: string[];
  profile: string | null;
  overrides: PostingSettingsLayer;
  /** The ids of the servers it posts to, in order, in place of its profile's; null takes the profile's, and an empty list every server that allows posting. */
  servers: number[] | null;
  /** Its archive encrypted with a password; null or left out, not encrypted. */
  password?: ArchivePasswordDraft | null;
}

/** A path's parts, and the separator it is written with. */
function pathParts(path: string): { parts: string[]; sep: "/" | "\\" } {
  const sep = !path.startsWith("/") && path.includes("\\") ? "\\" : "/";
  return {
    parts: path
      .split(/[\\/]+/)
      .filter((part, index) => part !== "" || index === 0),
    sep,
  };
}

/**
 * The folder that holds every input: the job's base folder, which the
 * posted files' paths are taken from. A folder input keeps its own name.
 */
export function inputsFolder(inputs: readonly string[]): string {
  if (inputs.length === 0) return "";
  const { sep } = pathParts(inputs[0]);
  let common: string[] | null = null;
  for (const input of inputs) {
    const parents = pathParts(input).parts.slice(0, -1);
    if (common === null) {
      common = parents;
      continue;
    }
    let shared = 0;
    while (
      shared < common.length &&
      shared < parents.length &&
      common[shared] === parents[shared]
    )
      shared += 1;
    common = common.slice(0, shared);
  }
  const parts = common ?? [];
  // The root itself: "/" or a drive such as "C:\".
  if (parts.length === 0) return sep;
  if (parts.length === 1) return parts[0] === "" ? sep : `${parts[0]}${sep}`;
  return parts.join(sep);
}

/** The last part of a path: what a job is named after by default. */
export function pathName(path: string): string {
  const parts = pathParts(path).parts;
  return parts[parts.length - 1] ?? "";
}

/** The job input the plan and the create take. */
export function jobInput(draft: PostingJobDraft, sevenZ = false) {
  const overrides = layerInput(draft.overrides);
  // A password only for a job that packs a 7z archive.
  const password = sevenZ ? draft.password : null;
  return {
    name: draft.name.trim(),
    baseDir: inputsFolder(draft.inputs),
    inputs: draft.inputs,
    ...(draft.profile ? { profile: draft.profile } : {}),
    ...(Object.keys(overrides).length > 0 ? { overrides } : {}),
    ...(Array.isArray(draft.servers) ? { servers: draft.servers } : {}),
    ...(password
      ? { archivePassword: password.text, passwordInNzb: password.inNzb }
      : {}),
  };
}

/** Whether a draft's password can be sent: none, or one of 1 to 128 characters. */
export function passwordReady(draft: PostingJobDraft): boolean {
  const password = draft.password;
  if (!password) return true;
  const length = [...password.text].length;
  return length > 0 && length <= MAX_ARCHIVE_PASSWORD;
}

/** Whether the draft names enough to plan or start: a name, a base folder and an input. */
export function draftReady(draft: PostingJobDraft): boolean {
  return draft.name.trim() !== "" && draft.inputs.length > 0;
}

/**
 * What the signed-in key may do on the Upload screens, as the API guards
 * them: READ lists and reads jobs, CONTROL also previews, makes, pauses,
 * resumes, cancels and removes them, and ADMIN also saves the defaults and
 * profiles. Nothing until the scope is known.
 */
export interface PostingAbilities {
  control: boolean;
  admin: boolean;
}

export function postingAbilities(
  scope: ApiKeyScope | null | undefined,
): PostingAbilities {
  return {
    control: scope === "CONTROL" || scope === "ADMIN",
    admin: scope === "ADMIN",
  };
}

/** Which new-job forms the server takes now: Usenet while posting is on, torrent while torrents are. */
export interface UploadAddsOffered {
  usenet: boolean;
  torrent: boolean;
}

/** The kinds of new job offered, in the order the Upload menu shows them. */
export function offeredKinds(offered: UploadAddsOffered): UploadKind[] {
  return [
    ...(offered.usenet ? (["USENET"] as const) : []),
    ...(offered.torrent ? (["TORRENT"] as const) : []),
  ];
}

/**
 * The kinds of new job a key may make now: each kind whose switch is on,
 * Usenet first, and none to a key that may not make a job.
 */
export function newJobKinds(
  offered: UploadAddsOffered,
  abilities: PostingAbilities,
): UploadKind[] {
  return abilities.control ? offeredKinds(offered) : [];
}

/**
 * The kinds of new job the Upload menu and the empty list offer: Usenet
 * always, since choosing it while posting is off asks to turn it on, and a
 * torrent while torrents are on. None to a key that may not make a job.
 */
export function listedJobKinds(
  offered: UploadAddsOffered,
  abilities: PostingAbilities,
): UploadKind[] {
  return newJobKinds({ usenet: true, torrent: offered.torrent }, abilities);
}

/** The numeric fields the form offers. */
export type PostingNumberField =
  | "articleBytes"
  | "lineLength"
  | "checkDelayMs"
  | "recoveryPercent"
  | "laneCount";

/**
 * The bounds the server holds each numeric field to; `max` null where it
 * sets none. Article size and line length are the engine's article limits,
 * the check delay is at most an hour, recovery is 1 to 100%, and a job needs at least one
 * connection.
 */
export const POSTING_NUMBER_BOUNDS: Record<
  PostingNumberField,
  { min: number; max: number | null }
> = {
  articleBytes: { min: 65_536, max: 1_048_576 },
  lineLength: { min: 64, max: 997 },
  checkDelayMs: { min: 0, max: 3_600_000 },
  recoveryPercent: { min: 1, max: 100 },
  laneCount: { min: 1, max: null },
};

/** A numeric field as typed: its value, or why it is refused. */
export type ParsedNumber =
  | { value: number | null; error: null }
  | { value: null; error: "notWhole" | "range" };

/**
 * A numeric field's text read: empty is not set, a whole number inside the
 * field's bounds is its value, and anything else is refused.
 */
export function parsePostingNumber(
  field: PostingNumberField,
  text: string,
): ParsedNumber {
  const trimmed = text.trim();
  if (trimmed === "") return { value: null, error: null };
  if (!/^\d+$/.test(trimmed)) return { value: null, error: "notWhole" };
  const value = Number(trimmed);
  const { min, max } = POSTING_NUMBER_BOUNDS[field];
  if (!Number.isSafeInteger(value) || value < min) {
    return { value: null, error: "range" };
  }
  if (max !== null && value > max) return { value: null, error: "range" };
  return { value, error: null };
}

/**
 * The text a numeric field shows: what was typed while it is refused or
 * still reads as the layer's value, else the layer's value.
 */
export function numberText(
  field: PostingNumberField,
  typed: string | undefined,
  current: number | null,
): string {
  if (typed !== undefined) {
    const parsed = parsePostingNumber(field, typed);
    if (parsed.error !== null || parsed.value === current) return typed;
  }
  return current === null ? "" : String(current);
}

/** The numeric fields whose shown text is refused, and why; empty when the form may be saved. */
export function refusedNumbers(
  typed: Partial<Record<PostingNumberField, string>>,
  layer: PostingSettingsLayer,
): { field: PostingNumberField; error: "notWhole" | "range" }[] {
  const refused: { field: PostingNumberField; error: "notWhole" | "range" }[] =
    [];
  for (const field of Object.keys(
    POSTING_NUMBER_BOUNDS,
  ) as PostingNumberField[]) {
    const { error } = parsePostingNumber(
      field,
      numberText(field, typed[field], layer[field]),
    );
    if (error !== null) refused.push({ field, error });
  }
  return refused;
}

/**
 * Whether a field offers Reset: it holds a value at this layer, or it holds
 * refused text, saved value or not.
 */
export function offersReset(
  layer: PostingLayer,
  refusedText: boolean,
): boolean {
  return layer === "JOB" || refusedText;
}

/**
 * A numeric field after Reset: its typed text gone, so no error, and no value
 * at this layer, so it follows the layer below. `layer` is returned as given
 * when it held no value there.
 */
export function resetNumber(
  field: PostingNumberField,
  typed: Partial<Record<PostingNumberField, string>>,
  layer: PostingSettingsLayer,
): {
  typed: Partial<Record<PostingNumberField, string>>;
  layer: PostingSettingsLayer;
} {
  const rest = { ...typed };
  delete rest[field];
  return {
    typed: rest,
    layer: layer[field] === null ? layer : { ...layer, [field]: null },
  };
}

/** What a plan does with its empty files and folders, each counted in its own number. */
export function planEmptyText(
  t: Translate,
  plan: {
    emptyFileCount: number;
    emptyDirCount: number;
    packsEmptyEntries: boolean;
    par3RecordsEmptyEntries: boolean;
  },
): string {
  const key = plan.packsEmptyEntries
    ? "next.posting.planEmptyPacked"
    : plan.par3RecordsEmptyEntries
      ? "next.posting.planEmptyRecorded"
      : "next.posting.planEmptyLeftOut";
  return t(key, {
    files: countLabel(t, "next.posting.planEmptyFiles", plan.emptyFileCount, {
      count: formatCount(plan.emptyFileCount),
    }),
    folders: countLabel(
      t,
      "next.posting.planEmptyFolders",
      plan.emptyDirCount,
      {
        count: formatCount(plan.emptyDirCount),
      },
    ),
  });
}

/** What happens to the folders a plan's files sit in; null when every file is in its picked folder. */
export function planFoldersText(
  t: Translate,
  plan: { filesInFolders: boolean; foldersNotCarried: boolean },
): string | null {
  if (!plan.filesInFolders) {
    return null;
  }
  return t(
    plan.foldersNotCarried
      ? "next.posting.planFoldersLost"
      : "next.posting.planFoldersKept",
  );
}

/**
 * The recovery size as a share of the payload: whole percent, or one
 * decimal place below 10%; null for an empty payload.
 */
export function recoveryShare(
  recoveryBytes: number,
  payloadBytes: number,
): string | null {
  if (payloadBytes <= 0) return null;
  const percent = (recoveryBytes / payloadBytes) * 100;
  const shown =
    percent < 10
      ? (Math.round(percent * 10) / 10).toString()
      : Math.round(percent).toString();
  return `${shown}%`;
}

/** A server a posting job posts to, and which of its routes its posts take. */
export interface PostingServerRoute {
  serverId: number;
  host: string;
  routeKind: "POSTING_ROUTE" | "DOWNLOAD_ROUTE";
  /** Whether it can be posted to now: it is active and allows posting. */
  mayPost: boolean;
}

/** A server a job or profile may choose, as the server list gives it. */
export interface PostingServerChoice {
  id: number;
  host: string;
  active: boolean;
  postingAllowed: boolean;
}

/** Whether a server's posts take a route of their own or the one its downloads take. */
export function postingRouteText(
  t: Translate,
  server: PostingServerRoute,
): string {
  return server.routeKind === "POSTING_ROUTE"
    ? t("next.posting.serverPostingRoute")
    : t("next.posting.serverDownloadRoute");
}

/** The path the posted NZB downloads from. */
export function uploadNzbPath(id: number): string {
  return `api/uploads/${id}/nzb`;
}

/** The path the made .torrent downloads from. */
export function uploadTorrentPath(id: number): string {
  return `api/uploads/${id}/torrent`;
}

export type TorrentCreateFormat = "V1" | "V2" | "HYBRID";

/** The format a new torrent job takes unless another is chosen; the server's own default. */
export const DEFAULT_TORRENT_FORMAT: TorrentCreateFormat = "HYBRID";

/** The piece sizes offered, in bytes: 16 KiB to 128 MiB, each a power of two. */
export const TORRENT_PIECE_SIZES: readonly number[] = Array.from(
  { length: 14 },
  (_, index) => 16_384 * 2 ** index,
);

/** A new torrent job as the form holds it. */
export interface TorrentJobDraft {
  sourcePath: string;
  format: TorrentCreateFormat;
  /** Bytes; null lets the server choose from the payload's size. */
  pieceLength: number | null;
  private: boolean;
  /** One URL per line; a blank line starts the next tier. */
  trackers: string;
  i2pOnly?: boolean;
  /** One URL per line. */
  webSeeds: string;
  comment: string;
  source: string;
  ignoreDotfiles: boolean;
  startSeeding: boolean;
}

export const EMPTY_TORRENT_DRAFT: TorrentJobDraft = {
  sourcePath: "",
  format: DEFAULT_TORRENT_FORMAT,
  pieceLength: null,
  private: false,
  trackers: "",
  webSeeds: "",
  comment: "",
  source: "",
  ignoreDotfiles: true,
  startSeeding: true,
};

/**
 * Tracker tiers as typed: one URL per line, and a blank line between tiers.
 * Blank lines in a row, or at either end, start no empty tier.
 */
export function parseTrackerTiers(text: string): string[][] {
  const tiers: string[][] = [[]];
  for (const line of text.split(/\r?\n/)) {
    const url = line.trim();
    if (url === "") {
      if (tiers[tiers.length - 1]!.length > 0) tiers.push([]);
    } else {
      tiers[tiers.length - 1]!.push(url);
    }
  }
  return tiers.filter((tier) => tier.length > 0);
}

/** URLs as typed, one per line, blanks dropped. */
export function parseLines(text: string): string[] {
  return text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line !== "");
}

/**
 * The lines, counted from 1 as shown, whose text is not a URL the server
 * takes. Blank lines are skipped, not counted out. An I2P-only torrent takes
 * I2P trackers over HTTP or UDP; a `udp:` host keeps its case, and the server
 * reads a name in any case but a `.b32.i2p` hash in lower case only.
 */
export function badUrlLines(text: string, i2pOnly = false): number[] {
  const bad: number[] = [];
  text.split(/\r?\n/).forEach((line, at) => {
    const url = line.trim();
    if (url === "") return;
    try {
      const parsed = new URL(url);
      if (
        i2pOnly &&
        (!/^(?:http|udp):$/.test(parsed.protocol) ||
          parsed.username ||
          parsed.password ||
          parsed.hostname.length > 255 ||
          !/^(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+i2p$/i.test(
            parsed.hostname,
          ) ||
          (/(^|\.)b32\.i2p$/i.test(parsed.hostname) &&
            !/^[a-z2-7]{51}[aq]\.b32\.i2p$/.test(parsed.hostname)))
      )
        bad.push(at + 1);
    } catch {
      bad.push(at + 1);
    }
  });
  return bad;
}

/** The torrent job input the plan and the create take: only what the draft sets. */
export function torrentInput(draft: TorrentJobDraft) {
  const trackers = parseTrackerTiers(draft.trackers);
  const webSeeds = draft.i2pOnly ? [] : parseLines(draft.webSeeds);
  const comment = draft.comment.trim();
  const source = draft.source.trim();
  return {
    sourcePath: draft.sourcePath.trim(),
    format: draft.format,
    ...(draft.pieceLength !== null ? { pieceLength: draft.pieceLength } : {}),
    private: draft.private,
    ignoreDotfiles: draft.ignoreDotfiles,
    startSeeding: draft.startSeeding,
    ...(trackers.length > 0 ? { trackers } : {}),
    ...(draft.i2pOnly ? { i2pOnly: true } : {}),
    ...(webSeeds.length > 0 ? { webSeeds } : {}),
    ...(comment !== "" ? { comment } : {}),
    ...(source !== "" ? { source } : {}),
  };
}

/** Whether the draft names enough to plan or start: a source. */
export function torrentDraftReady(draft: TorrentJobDraft): boolean {
  return draft.sourcePath.trim() !== "";
}

/**
 * What a server connection test tried, as a key: the server's fields, and
 * the posting fields too when it left by the posting route. A result
 * stands only while the editor's fields give the same key.
 */
export function connectionTestKey(
  server: unknown,
  posting: unknown,
  postingRoute: boolean,
): string {
  return JSON.stringify(postingRoute ? { server, posting } : { server });
}
