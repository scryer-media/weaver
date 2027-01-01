// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import type { SavePaths } from "./client-import";
import type { PageVisibility } from "./timers";
import { codedSentence, refusalCode, refusalKey } from "../../lib/refusal.ts";

/** The import of qBittorrent's torrents: its files, what the daemon said of each, and the requests. */

export type PathState = "USABLE" | "MISSING" | "NOT_A_FOLDER" | "NOT_MAPPED";

/** `NOT_KNOWN`: nothing sent says where qBittorrent moves the files. */
export type FinalState = "STAYS" | "MOVES" | "NOT_KNOWN";

export type ImportOutcome = "ADDED" | "ALREADY_HERE" | "REFUSED";

export type GoalAction = "STOP" | "REMOVE" | "REMOVE_WITH_DATA" | "SUPER_SEED";

/** Why the daemon would not, or did not, bring a torrent over. */
export const IMPORT_REFUSALS = [
  "STILL_REMOVING",
  "NOT_MAPPED",
  "FINAL_NOT_MAPPED",
  "FOLDER_MISSING",
  "NOT_A_FOLDER",
  "UNKNOWN_FILE_PRIORITY",
  "INVALID_NAME",
  "NAME_TAKEN",
  "LINKED_PATH",
  "SHARED_FILE",
  "RENAME_FAILED",
  "EXECUTABLE_FILE",
  "UNNAMED",
  "FILES_LEAVING",
  "TORRENTS_DISABLED",
  "INVALID_TORRENT",
  "STOPPING",
  "FAILED",
] as const;

export type ImportRefusal = (typeof IMPORT_REFUSALS)[number];

export type ImportMode = "preview" | "apply";

export interface PathPair {
  from: string;
  to: string;
}

/** What the daemon answers for one torrent. */
export interface TorrentAnswer {
  id: string;
  name: string;
  infoHashV1: string | null;
  infoHashV2: string | null;
  sizeBytes: number | null;
  sourcePath: string | null;
  mappedPath: string | null;
  pathState: PathState;
  /** Whether qBittorrent's settings, not the torrent, say where it is saved. */
  autoManaged: boolean;
  finalState: FinalState;
  /** Where the files go once the torrent is finished, for `MOVES`. */
  finalSourcePath: string | null;
  finalMappedPath: string | null;
  filesTotal: number;
  filesFound: number;
  /** The files the import renames: out of `.unwanted`, and without `.!qB`. */
  unfinishedNames: number;
  category: string | null;
  categoryKnown: boolean;
  tags: string[];
  wasRunning: boolean;
  private: boolean;
  hasMetadata: boolean;
  alreadyHere: boolean;
  /** Null when no goal applies. */
  goal: { met: boolean; action: GoalAction } | null;
  outcome: ImportOutcome | null;
  /** After a preview, what an import would be refused for as things stand. */
  refusal: ImportRefusal | null;
  /** Set for a torrent that is here, added now or before. */
  jobId: number | null;
}

/** Why a request brought no answer. */
export type ImportFailure =
  | { kind: "CODE"; code: string; reason?: string }
  | { kind: "STATUS"; status: number }
  | { kind: "FILE_UNREADABLE" }
  | { kind: "NETWORK" };

export const RESUME_FILE_MAX = 256 * 1024 * 1024;
export const TORRENT_FILE_MAX = 100 * 1024 * 1024;
/** The daemon refuses a larger queue file. */
export const QUEUE_FILE_MAX = 4_800_000;
export const PATH_MAP_MAX = 64;
export const PREVIEWS_IN_FLIGHT = 4;
export const IMPORT_PAGE_SIZE = 100;

export const TORRENT_IMPORT_CODES = [
  "TORRENT_IMPORT_TOO_LARGE",
  "TORRENT_IMPORT_INVALID",
  "TORRENT_IMPORT_BAD_REQUEST",
  "TORRENTS_DISABLED",
  "TORRENT_IMPORT_FAILED",
] as const;

/** What is wrong with files refused with `TORRENT_IMPORT_INVALID`. */
export const TORRENT_INVALID_REASONS = [
  "NOT_BENCODE",
  "NOT_A_DICTIONARY",
  "TOO_DEEP",
  "TOO_MANY",
  "MISSING_KEY",
  "WRONG_TYPE",
  "NOT_UTF8",
  "INVALID_VALUE",
  "INFO_HASH_MISMATCH",
] as const;

/** Refusals of the caller, not of the file: every other request would meet the same. */
export const ACCESS_CODES = [
  "AUTHENTICATION_REQUIRED",
  "INVALID_API_KEY",
  "BROWSER_VERIFICATION_REQUIRED",
  "FORBIDDEN",
] as const;

const isAccessCode = (code: string) =>
  (ACCESS_CODES as readonly string[]).includes(code);

/* ------------------------------------------------------------------- files */

export interface TorrentFiles {
  /** qBittorrent's id for the torrent, which both files are named by. */
  id: string;
  resume: File;
  /** Null for a magnet link whose metadata never came. */
  torrent: File | null;
}

export interface PickedFolder {
  torrents: TorrentFiles[];
  queue: File | null;
}

const RESUME_SUFFIX = ".fastresume";
const TORRENT_SUFFIX = ".torrent";

/** Pairs a folder's files by base name. A file that is of no torrent is left out. */
export function pairFiles(files: Iterable<File>): PickedFolder {
  const resumes: { folder: string; base: string; file: File }[] = [];
  const torrents = new Map<string, File>();
  const queues = new Map<string, File>();
  for (const file of files) {
    const path = file.webkitRelativePath || file.name;
    const folder = path.slice(0, path.lastIndexOf("/") + 1);
    const name = path.slice(folder.length);
    if (name.endsWith(RESUME_SUFFIX)) {
      const base = name.slice(0, -RESUME_SUFFIX.length);
      if (base !== "") {
        resumes.push({ folder, base, file });
      }
    } else if (name.endsWith(TORRENT_SUFFIX)) {
      torrents.set(folder + name.slice(0, -TORRENT_SUFFIX.length), file);
    } else if (name === "queue") {
      queues.set(folder, file);
    }
  }
  const byId = new Map<string, TorrentFiles>();
  let queue: File | null = null;
  for (const { folder, base, file } of resumes) {
    const id = base.toLowerCase();
    queue ??= queues.get(folder) ?? null;
    if (!byId.has(id)) {
      const torrent = torrents.get(folder + base) ?? null;
      byId.set(id, { id, resume: file, torrent });
    }
  }
  return { torrents: [...byId.values()], queue };
}

export function overLimit({ resume, torrent }: TorrentFiles): boolean {
  return (
    resume.size > RESUME_FILE_MAX ||
    (torrent !== null && torrent.size > TORRENT_FILE_MAX)
  );
}

/* --------------------------------------------------------------- path map */

/** What paths look like on this server; null until that is known. */
export type PathStyle = "POSIX" | "WINDOWS" | null;

const climbs = (path: string, separators: RegExp) =>
  path.split(separators).includes("..");

/** Whether the daemon takes the path as one of qBittorrent's, whatever system that ran on. */
const isSourcePath = (path: string) =>
  /^(?:[/\\]|[a-z]:(?:[/\\]|$))/i.test(path) && !climbs(path, /[/\\]/);

/** Whether the daemon takes the path as one of this server's. */
function isServerPath(path: string, style: PathStyle): boolean {
  const posix = path.startsWith("/") && !climbs(path, /\//);
  const windows =
    /^(?:[/\\]{2}|[a-z]:[/\\])/i.test(path) && !climbs(path, /[/\\]/);
  switch (style) {
    case "POSIX":
      return posix;
    case "WINDOWS":
      return windows;
    case null:
      return posix || windows;
  }
}

export type PairSide = "FROM" | "TO";

/** The side of a pair the daemon would refuse. A pair with nothing in it yet has none. */
export function pairProblem(
  { from, to }: PathPair,
  style: PathStyle,
): PairSide | null {
  if (from === "" && to === "") {
    return null;
  }
  if (!isSourcePath(from)) {
    return "FROM";
  }
  return isServerPath(to, style) ? null : "TO";
}

export function pairProblemKey(side: PairSide): string {
  switch (side) {
    case "FROM":
      return "next.torrentImport.pathMapFrom";
    case "TO":
      return "next.torrentImport.pathMapTo";
  }
}

/** The pairs the daemon takes, which are the ones sent. */
export function sentPairs(
  pairs: readonly PathPair[],
  style: PathStyle,
): PathPair[] {
  return pairs
    .filter((pair) => pair.from !== "" && pairProblem(pair, style) === null)
    .map(({ from, to }) => ({ from, to }));
}

const KEPT_PATH_MAP_KEY = "weaver.torrentImport.pathMap";
/** More pairs or longer paths than these in storage were not written here. */
const KEPT_PAIRS_MAX = 64;
const KEPT_PATH_MAX = 4096;

const keptPath = (value: unknown): value is string =>
  typeof value === "string" && value.length <= KEPT_PATH_MAX;

/**
 * The path mapping this browser last had on the import page, so a reload does
 * not empty it. None when storage is blocked or holds anything else.
 */
export function keptPathMap(
  storage: () => Storage = () => window.localStorage,
): PathPair[] {
  let read: unknown;
  try {
    read = JSON.parse(storage().getItem(KEPT_PATH_MAP_KEY) ?? "[]");
  } catch {
    return [];
  }
  if (!Array.isArray(read) || read.length > KEPT_PAIRS_MAX) {
    return [];
  }
  const pairs: PathPair[] = [];
  for (const pair of read) {
    if (!Array.isArray(pair) || pair.length !== 2) {
      return [];
    }
    const [from, to]: unknown[] = pair;
    if (!keptPath(from) || !keptPath(to)) {
      return [];
    }
    pairs.push({ from, to });
  }
  return pairs;
}

/** Keeps the pairs that say anything, for `keptPathMap`. */
export function keepPathMap(
  pairs: readonly PathPair[],
  storage: () => Storage = () => window.localStorage,
): void {
  const kept = pairs
    .filter(({ from, to }) => from !== "" || to !== "")
    .slice(0, KEPT_PAIRS_MAX)
    .map(({ from, to }) => [from, to]);
  try {
    if (kept.length === 0) {
      storage().removeItem(KEPT_PATH_MAP_KEY);
    } else {
      storage().setItem(KEPT_PATH_MAP_KEY, JSON.stringify(kept));
    }
  } catch {
    // Storage can be blocked; the mapping then lasts until the page reloads.
  }
}

// Loose on purpose: a path matched here that the daemon maps otherwise costs
// one more preview, while one missed would keep a stale row.
const comparable = (path: string) =>
  path.trim().replaceAll("\\", "/").replace(/\/+$/, "").toLowerCase();

/** Whether going from one map to the other can change where a path leads. */
export function pathAffected(
  before: readonly PathPair[],
  after: readonly PathPair[],
): (sourcePath: string | null) => boolean {
  const key = ({ from, to }: PathPair) => JSON.stringify([from, to]);
  const held = new Set(before.map(key));
  const next = new Set(after.map(key));
  const changed = [
    ...before.filter((pair) => !next.has(key(pair))),
    ...after.filter((pair) => !held.has(key(pair))),
  ].map(({ from }) => comparable(from));
  return (sourcePath) => {
    if (sourcePath === null) {
      return false;
    }
    const path = comparable(sourcePath);
    return changed.some((from) => path === from || path.startsWith(`${from}/`));
  };
}

/* -------------------------------------------------------------------- rows */

export interface ImportRow extends TorrentFiles {
  /** `WAITING` for a preview, under way, or as the last answer left it. */
  state: "WAITING" | "SENDING" | "SETTLED";
  answer: TorrentAnswer | null;
  failure: ImportFailure | null;
  /** Taken out by hand: every row that can be imported is otherwise in. */
  deselected: boolean;
}

/** Whether the row's import is over: the torrent is here. */
function finished({ answer }: ImportRow): boolean {
  return answer?.outcome === "ADDED" || answer?.outcome === "ALREADY_HERE";
}

/** Whether a preview found that an import would be refused. One that was refused can be tried again. */
const blocked = ({ outcome, refusal }: TorrentAnswer) =>
  outcome === null && refusal !== null;

export function isSelectable(row: ImportRow): boolean {
  return (
    row.state === "SETTLED" &&
    row.answer !== null &&
    row.answer.pathState === "USABLE" &&
    !row.answer.alreadyHere &&
    !blocked(row.answer) &&
    !finished(row)
  );
}

export const isSelected = (row: ImportRow) =>
  isSelectable(row) && !row.deselected;

const names = new Intl.Collator(undefined, { numeric: true });

/** The ids in qBittorrent's queue order, and the rest after them by name. */
export function importOrder(
  rows: Iterable<Pick<ImportRow, "id" | "answer">>,
  queue: readonly string[],
): string[] {
  const ranks = new Map(queue.map((id, index) => [id.toLowerCase(), index]));
  return [...rows]
    .map(({ id, answer }) => ({
      id,
      rank: ranks.get(id) ?? queue.length,
      name: answer?.name ?? id,
    }))
    .sort(
      (a, b) =>
        a.rank - b.rank ||
        names.compare(a.name, b.name) ||
        (a.id < b.id ? -1 : 1),
    )
    .map(({ id }) => id);
}

export const pageCountOf = (total: number) =>
  Math.max(1, Math.ceil(total / IMPORT_PAGE_SIZE));

export function pageOf<T>(items: readonly T[], pageIndex: number): T[] {
  const start = pageIndex * IMPORT_PAGE_SIZE;
  return items.slice(start, start + IMPORT_PAGE_SIZE);
}

/* ---------------------------------------------------------------- requests */

/**
 * Sends each item in order, at most `limit` at once. Nothing new starts while
 * the page is hidden or once `signal` aborts; it resolves when the last one
 * under way ends.
 */
export function runLimited<T>(
  items: readonly T[],
  limit: number,
  send: (item: T) => Promise<void>,
  { signal, visibility }: { signal: AbortSignal; visibility: PageVisibility },
): Promise<void> {
  return new Promise((resolve, reject) => {
    let next = 0;
    let active = 0;
    const settle = (end: () => void) => {
      unsubscribe();
      signal.removeEventListener("abort", pump);
      end();
    };
    const pump = () => {
      while (
        active < limit &&
        next < items.length &&
        !signal.aborted &&
        visibility.visible()
      ) {
        const item = items[next]!;
        next += 1;
        active += 1;
        send(item).then(
          () => {
            active -= 1;
            pump();
          },
          (error: unknown) => settle(() => reject(error)),
        );
      }
      if (active === 0 && (signal.aborted || next === items.length)) {
        settle(resolve);
      }
    };
    const unsubscribe = visibility.subscribe(pump);
    signal.addEventListener("abort", pump);
    pump();
  });
}

export type Sent<T> =
  { kind: "ANSWER"; answer: T } | { kind: "FAILED"; failure: ImportFailure };

export interface ImportSender {
  torrent(
    files: TorrentFiles,
    mode: ImportMode,
    pathMap: readonly PathPair[],
    savePaths: SavePaths | null,
    signal: AbortSignal,
  ): Promise<Sent<TorrentAnswer>>;
  /** The ids of qBittorrent's queue file, in its order. */
  queue(file: File, signal: AbortSignal): Promise<Sent<string[]>>;
}

/** The fields go in this order: the daemon reads the request before the files. */
export function torrentForm(
  { resume, torrent }: TorrentFiles,
  mode: ImportMode,
  pathMap: readonly PathPair[],
  savePaths: SavePaths | null,
): FormData {
  const form = new FormData();
  form.append("request", JSON.stringify({ mode, pathMap, savePaths }));
  form.append("resume", resume);
  if (torrent !== null) {
    form.append("torrent", torrent);
  }
  return form;
}

/** What an answer other than 200 says went wrong: its code, or else its status. */
export function failureOf(status: number, body: unknown): ImportFailure {
  if (typeof body === "object" && body !== null && "code" in body) {
    if (typeof body.code === "string") {
      const { code } = body;
      return "reason" in body && typeof body.reason === "string"
        ? { kind: "CODE", code, reason: body.reason }
        : { kind: "CODE", code };
    }
  }
  return { kind: "STATUS", status };
}

/** A request also fails when a file changed or went since it was picked. */
async function readable(files: readonly File[]): Promise<boolean> {
  try {
    for (const file of files) {
      await file.slice(0, 1).arrayBuffer();
    }
    return true;
  } catch {
    return false;
  }
}

export function createImportSender(
  post: (
    path: string,
    form: FormData,
    signal: AbortSignal,
  ) => Promise<Response>,
): ImportSender {
  const send = async (
    path: string,
    form: FormData,
    files: readonly File[],
    signal: AbortSignal,
  ): Promise<Sent<object>> => {
    let response: Response;
    try {
      response = await post(path, form, signal);
    } catch {
      return {
        kind: "FAILED",
        failure:
          signal.aborted || (await readable(files))
            ? { kind: "NETWORK" }
            : { kind: "FILE_UNREADABLE" },
      };
    }
    const body: unknown = await response.json().catch(() => null);
    return response.ok && typeof body === "object" && body !== null
      ? { kind: "ANSWER", answer: body }
      : { kind: "FAILED", failure: failureOf(response.status, body) };
  };
  return {
    torrent: async (files, mode, pathMap, savePaths, signal) => {
      const sent = await send(
        "api/import/qbittorrent/torrent",
        torrentForm(files, mode, pathMap, savePaths),
        files.torrent === null ? [files.resume] : [files.resume, files.torrent],
        signal,
      );
      return sent.kind === "FAILED"
        ? sent
        : { kind: "ANSWER", answer: sent.answer as TorrentAnswer };
    },
    queue: async (file, signal) => {
      const form = new FormData();
      form.append("queue", file);
      const sent = await send(
        "api/import/qbittorrent/queue",
        form,
        [file],
        signal,
      );
      return sent.kind === "FAILED"
        ? sent
        : { kind: "ANSWER", answer: (sent.answer as { ids: string[] }).ids };
    },
  };
}

/** Whether the rest of a run would fail the same way, whatever its file. */
export function stopsRun(failure: ImportFailure): boolean {
  switch (failure.kind) {
    case "NETWORK":
      return true;
    case "CODE":
      return (
        isAccessCode(failure.code) ||
        refusalCode(failure.code) === "TORRENTS_DISABLED"
      );
    case "STATUS":
      return failure.status === 401 || failure.status === 403;
    case "FILE_UNREADABLE":
      return false;
  }
}

/* ------------------------------------------------------------------ import */

export type ImportPhase = "IDLE" | "QUEUE" | "PREVIEW" | "IMPORT";

export interface ImportTotals {
  states: Record<PathState, number>;
  alreadyHere: number;
  selectable: number;
  selected: number;
  added: number;
  refused: number;
  failed: number;
}

/** All a screen draws: one page of the rows, and counts of every one. */
export interface ImportView {
  phase: ImportPhase;
  /** Whether a folder has been picked. */
  picked: boolean;
  total: number;
  totals: ImportTotals;
  /** How far the run under way is; null while there is none. */
  progress: { done: number; of: number } | null;
  /** Why the last run ended early. */
  failure: ImportFailure | null;
  rows: ImportRow[];
  pageIndex: number;
  pageCount: number;
}

export interface TorrentImport {
  view(): ImportView;
  subscribe(onChange: () => void): () => void;
  load(files: Iterable<File>): Promise<void>;
  setPathMap(pairs: readonly PathPair[], style: PathStyle): Promise<void>;
  setSavePaths(savePaths: SavePaths | null): Promise<void>;
  preview(): Promise<void>;
  importSelected(): Promise<void>;
  stop(): void;
  showPage(pageIndex: number): void;
  select(id: string, selected: boolean): void;
  selectPage(selected: boolean): void;
  selectAll(selected: boolean): void;
}

const noTotals = (): ImportTotals => ({
  states: { USABLE: 0, MISSING: 0, NOT_A_FOLDER: 0, NOT_MAPPED: 0 },
  alreadyHere: 0,
  selectable: 0,
  selected: 0,
  added: 0,
  refused: 0,
  failed: 0,
});

/** Adds one row to the counts, or with `by` of -1 takes it out. */
function count(totals: ImportTotals, row: ImportRow, by: 1 | -1): void {
  if (row.answer !== null) {
    totals.states[row.answer.pathState] += by;
    if (row.answer.alreadyHere) totals.alreadyHere += by;
    switch (row.answer.outcome) {
      case "ADDED":
        totals.added += by;
        break;
      case "REFUSED":
        totals.refused += by;
        break;
      case null:
        if (blocked(row.answer)) totals.refused += by;
        break;
      case "ALREADY_HERE":
        break;
    }
  }
  if (row.failure !== null) totals.failed += by;
  if (isSelectable(row)) totals.selectable += by;
  if (isSelected(row)) totals.selected += by;
}

/** Holds the picked files and their rows, and runs one kind of request at a time. */
export function createTorrentImport({
  sender,
  visibility,
  savePaths = null,
  pathMap = [],
}: {
  sender: ImportSender;
  visibility: PageVisibility;
  savePaths?: SavePaths | null;
  /** The pairs to begin with, as `sentPairs` gives them. */
  pathMap?: readonly PathPair[];
}): TorrentImport {
  const listeners = new Set<() => void>();
  const rows = new Map<string, ImportRow>();
  const sending = new Set<string>();
  let order: string[] = [];
  let queue: readonly string[] = [];
  let totals = noTotals();
  let picked = false;
  let pageIndex = 0;
  let phase: ImportPhase = "IDLE";
  let failure: ImportFailure | null = null;
  let progress: { done: number; of: number } | null = null;
  let running: { controller: AbortController; ids: readonly string[] } | null =
    null;

  const snapshot = (): ImportView => ({
    phase,
    picked,
    total: order.length,
    totals: { ...totals, states: { ...totals.states } },
    progress,
    failure,
    rows: pageOf(order, pageIndex).map((id) => rows.get(id)!),
    pageIndex,
    pageCount: pageCountOf(order.length),
  });
  let current = snapshot();
  const publish = () => {
    current = snapshot();
    for (const listener of listeners) {
      listener();
    }
  };

  const put = (row: ImportRow) => {
    const before = rows.get(row.id);
    if (before) count(totals, before, -1);
    rows.set(row.id, row);
    count(totals, row, 1);
  };

  const change = (id: string, next: Partial<ImportRow>) => {
    const row = rows.get(id);
    if (row) put({ ...row, ...next });
  };

  /** Ends what is under way at once: a late answer finds its run gone. */
  const halt = () => {
    running?.controller.abort();
    running = null;
    progress = null;
    for (const id of sending) {
      // An import cut short may have landed, and says so when sent again.
      change(id, { state: phase === "IMPORT" ? "SETTLED" : "WAITING" });
    }
    sending.clear();
    phase = "IDLE";
  };

  const sort = () => {
    order = importOrder(rows.values(), queue);
  };

  const begin = (
    next: Exclude<ImportPhase, "IDLE">,
    ids: readonly string[],
  ): AbortController => {
    const controller = new AbortController();
    running = { controller, ids };
    phase = next;
    failure = null;
    return controller;
  };

  const run = async (
    next: "PREVIEW" | "IMPORT",
    ids: readonly string[],
    limit: number,
  ) => {
    if (ids.length === 0) {
      publish();
      return;
    }
    const { signal } = begin(next, ids);
    progress = { done: 0, of: ids.length };
    publish();
    await runLimited(
      ids,
      limit,
      async (id) => {
        const row = rows.get(id)!;
        change(id, { state: "SENDING", failure: null });
        sending.add(id);
        publish();
        const sent = await sender.torrent(
          row,
          next === "PREVIEW" ? "preview" : "apply",
          pathMap,
          savePaths,
          signal,
        );
        if (signal.aborted) {
          return;
        }
        if (sent.kind === "FAILED" && stopsRun(sent.failure)) {
          halt();
          failure = sent.failure;
          publish();
          return;
        }
        sending.delete(id);
        progress = { done: (progress?.done ?? 0) + 1, of: ids.length };
        if (sent.kind === "ANSWER") {
          change(id, { state: "SETTLED", answer: sent.answer });
        } else {
          change(id, {
            state: "SETTLED",
            failure: sent.failure,
            // A failed import leaves standing what the preview found.
            ...(next === "PREVIEW" ? { answer: null } : null),
          });
        }
        publish();
      },
      { signal, visibility },
    );
    if (signal.aborted) {
      return;
    }
    running = null;
    progress = null;
    phase = "IDLE";
    // The names are known only now.
    if (next === "PREVIEW") sort();
    publish();
  };

  const previewRows = (ids: readonly string[]) => {
    for (const id of ids) {
      change(id, { state: "WAITING" });
    }
    return run("PREVIEW", ids, PREVIEWS_IN_FLIGHT);
  };

  /** Takes a change that leaves the answers of the `affected` rows stale, and previews those again. */
  const previewAffected = async (affected: (row: ImportRow) => boolean) => {
    // What a preview under way had left is still owed, after the change.
    const owed = new Set<string>();
    if (phase === "PREVIEW" && running !== null) {
      const { ids } = running;
      const stale = [...rows.values()].some(
        (row) => row.state === "SENDING" || affected(row),
      );
      if (!stale) {
        return;
      }
      halt();
      for (const id of ids) {
        if (rows.get(id)?.state === "WAITING") owed.add(id);
      }
    }
    for (const row of rows.values()) {
      if (!finished(row) && affected(row)) {
        owed.add(row.id);
      }
    }
    if (owed.size > 0) {
      await previewRows(order.filter((id) => owed.has(id)));
    }
  };

  const selectRows = (ids: readonly string[], selected: boolean) => {
    for (const id of ids) {
      change(id, { deselected: !selected });
    }
    publish();
  };

  return {
    view: () => current,
    subscribe(onChange) {
      listeners.add(onChange);
      return () => listeners.delete(onChange);
    },
    async load(files) {
      halt();
      const folder = pairFiles(files);
      rows.clear();
      totals = noTotals();
      queue = [];
      pageIndex = 0;
      picked = true;
      failure = null;
      for (const torrent of folder.torrents) {
        const refused = overLimit(torrent);
        put({
          ...torrent,
          state: refused ? "SETTLED" : "WAITING",
          answer: null,
          failure: refused
            ? { kind: "CODE", code: "TORRENT_IMPORT_TOO_LARGE" }
            : null,
          deselected: false,
        });
      }
      sort();
      if (folder.queue === null) {
        publish();
        return;
      }
      if (folder.queue.size > QUEUE_FILE_MAX) {
        failure = { kind: "CODE", code: "TORRENT_IMPORT_TOO_LARGE" };
        publish();
        return;
      }
      const { signal } = begin("QUEUE", []);
      publish();
      const sent = await sender.queue(folder.queue, signal);
      if (signal.aborted) {
        return;
      }
      running = null;
      phase = "IDLE";
      if (sent.kind === "ANSWER") {
        queue = sent.answer;
        sort();
      } else {
        failure = sent.failure;
      }
      publish();
    },
    async setPathMap(pairs, style) {
      const next = sentPairs(pairs, style);
      if (
        phase === "IMPORT" ||
        JSON.stringify(next) === JSON.stringify(pathMap)
      ) {
        return;
      }
      const leads = pathAffected(pathMap, next);
      const affected = ({ answer }: ImportRow) =>
        leads(answer?.sourcePath ?? null) ||
        leads(answer?.finalSourcePath ?? null);
      pathMap = next;
      await previewAffected(affected);
    },
    async setSavePaths(next) {
      if (
        phase === "IMPORT" ||
        JSON.stringify(next) === JSON.stringify(savePaths)
      ) {
        return;
      }
      savePaths = next;
      await previewAffected(({ answer }) => answer?.autoManaged ?? false);
    },
    async preview() {
      const open = order
        .map((id) => rows.get(id)!)
        .filter((row) => !finished(row) && !overLimit(row));
      const unseen = open.filter(
        (row) => row.state === "WAITING" || row.answer === null,
      );
      // With every row previewed, they are all read again.
      await previewRows(
        (unseen.length > 0 ? unseen : open).map(({ id }) => id),
      );
    },
    async importSelected() {
      sort();
      await run(
        "IMPORT",
        order.filter((id) => isSelected(rows.get(id)!)),
        1,
      );
    },
    stop() {
      halt();
      publish();
    },
    showPage(next) {
      pageIndex = Math.max(0, Math.min(pageCountOf(order.length) - 1, next));
      publish();
    },
    select: (id, selected) => selectRows([id], selected),
    selectPage: (selected) => selectRows(pageOf(order, pageIndex), selected),
    selectAll: (selected) => selectRows(order, selected),
  };
}

/* ------------------------------------------------------------------ labels */

/** A value this build has no name for shows as the daemon sent it. */
function unnamed(value: never): string {
  return String(value);
}

export function pathStateLabelKey(state: PathState): string {
  switch (state) {
    case "USABLE":
      return "next.torrentImport.usable";
    case "MISSING":
      return "next.torrentImport.folderMissing";
    case "NOT_A_FOLDER":
      return "next.firstRun.import.notAFolder";
    case "NOT_MAPPED":
      return "next.torrentImport.notMapped";
    default:
      return unnamed(state);
  }
}

/** The line under a torrent's path: where its files go, or null when they stay. */
export function finalPathLine(
  t: Translate,
  answer: Pick<
    TorrentAnswer,
    "finalState" | "finalMappedPath" | "finalSourcePath"
  >,
): string | null {
  switch (answer.finalState) {
    case "STAYS":
      return null;
    case "MOVES":
      return `→ ${answer.finalMappedPath ?? answer.finalSourcePath ?? ""}`;
    case "NOT_KNOWN":
      return t("next.torrentImport.finalNotKnown");
    default:
      return unnamed(answer.finalState);
  }
}

export function goalActionLabelKey(action: GoalAction): string {
  switch (action) {
    case "STOP":
      return "next.seeding.actionStop";
    case "REMOVE":
      return "next.seeding.actionRemove";
    case "REMOVE_WITH_DATA":
      return "next.seeding.actionRemoveWithData";
    case "SUPER_SEED":
      return "next.seeding.actionSuperSeed";
    default:
      return unnamed(action);
  }
}

const refusedKey = (code: string) => `next.torrentImport.refused.${code}`;

/**
 * Where the sentence for a code is. The access ones, and the one for torrents
 * turned off, are this screen's own: other screens show the daemon's words.
 */
export function importCodeKey(code: string): string {
  if (isAccessCode(code)) {
    return `next.torrentImport.access.${code}`;
  }
  return refusalCode(code) === "TORRENTS_DISABLED"
    ? refusedKey(code)
    : refusalKey(code);
}

/** Why a torrent is not brought over, or the code itself when this build has no sentence for it. */
export const importRefusalText = (t: Translate, refusal: ImportRefusal) =>
  codedSentence(t, refusedKey(refusal), {}, refusal);

/** The sentence for a code, or the code itself when this build has none. */
export const importCodeText = (t: Translate, code: string) =>
  codedSentence(t, importCodeKey(code), {}, code);

export function failureText(t: Translate, failure: ImportFailure): string {
  switch (failure.kind) {
    case "CODE":
      return failure.reason === undefined
        ? importCodeText(t, failure.code)
        : codedSentence(
            t,
            `next.torrentImport.invalid.${failure.reason}`,
            {},
            importCodeText(t, failure.code),
          );
    case "STATUS":
      return t("next.backup.requestFailed", { status: failure.status });
    case "FILE_UNREADABLE":
      return t("next.torrentImport.fileUnreadable");
    case "NETWORK":
      return t("next.networking.requestFailed");
  }
}
