// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  ACCESS_CODES,
  createImportSender,
  createTorrentImport,
  failureOf,
  failureText,
  finalPathLine,
  IMPORT_REFUSALS,
  importCodeText,
  importOrder,
  importRefusalText,
  isSelectable,
  isSelected,
  keepPathMap,
  keptPathMap,
  overLimit,
  pageCountOf,
  pageOf,
  pairFiles,
  pairProblem,
  pathAffected,
  QUEUE_FILE_MAX,
  RESUME_FILE_MAX,
  runLimited,
  sentPairs,
  TORRENT_FILE_MAX,
  TORRENT_IMPORT_CODES,
  TORRENT_INVALID_REASONS,
  torrentForm,
  type ImportMode,
  type ImportRow,
  type ImportSender,
  type PathPair,
  type Sent,
  type TorrentAnswer,
} from "../src/next/data/torrent-import.ts";
import type { SavePaths } from "../src/next/data/client-import.ts";
import { refusalKey } from "../src/lib/refusal.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";
import { serverCodes } from "./refusal-codes.ts";

const picked = (path: string, size?: number): File => {
  const file = new File(["x"], path.slice(path.lastIndexOf("/") + 1));
  Object.defineProperty(file, "webkitRelativePath", { value: path });
  if (size !== undefined) {
    Object.defineProperty(file, "size", { value: size });
  }
  return file;
};

const answer = (
  id: string,
  over: Partial<TorrentAnswer> = {},
): TorrentAnswer => ({
  id,
  name: id,
  infoHashV1: id,
  infoHashV2: null,
  sizeBytes: 1,
  sourcePath: "/downloads",
  mappedPath: "/data",
  pathState: "USABLE",
  autoManaged: false,
  finalState: "STAYS",
  finalSourcePath: null,
  finalMappedPath: null,
  filesTotal: 1,
  filesFound: 1,
  unfinishedNames: 0,
  category: null,
  categoryKnown: false,
  tags: [],
  wasRunning: true,
  private: false,
  hasMetadata: true,
  alreadyHere: false,
  goal: null,
  outcome: null,
  refusal: null,
  jobId: null,
  ...over,
});

const row = (over: Partial<ImportRow> = {}): ImportRow => ({
  id: "a",
  resume: picked("BT_backup/a.fastresume"),
  torrent: null,
  state: "SETTLED",
  answer: answer("a"),
  failure: null,
  deselected: false,
  ...over,
});

const visible = { visible: () => true, subscribe: () => () => {} };

/** Lets every promise that can go on do so. */
const settled = () => new Promise((resolve) => setImmediate(resolve));

/** A sender whose requests wait until the test answers them. */
function heldSender(queue: Sent<string[]> = { kind: "ANSWER", answer: [] }) {
  const requests: {
    id: string;
    mode: ImportMode;
    pathMap: readonly PathPair[];
    savePaths: SavePaths | null;
    signal: AbortSignal;
    settle: (sent: Sent<TorrentAnswer>) => void;
  }[] = [];
  const sender: ImportSender = {
    torrent: ({ id }, mode, pathMap, savePaths, signal) =>
      new Promise((settle) => {
        requests.push({ id, mode, pathMap, savePaths, signal, settle });
      }),
    queue: () => Promise.resolve(queue),
  };
  /** Answers the oldest request that waits. */
  const next = async (sent?: Sent<TorrentAnswer>) => {
    const request = requests.shift();
    assert.ok(request, "a request waits");
    request.settle(sent ?? { kind: "ANSWER", answer: answer(request.id) });
    await settled();
    return request;
  };
  return { sender, requests, next };
}

const folder = (...ids: string[]) =>
  ids.map((id) => picked(`BT_backup/${id}.fastresume`));

test("files pair by base name, a magnet has none, and the rest is ignored", () => {
  const resume = picked("BT_backup/AB.fastresume");
  const torrent = picked("BT_backup/AB.torrent");
  const magnet = picked("BT_backup/cd.fastresume");
  const queue = picked("BT_backup/queue");
  assert.deepEqual(
    pairFiles([
      torrent,
      picked("BT_backup/.DS_Store"),
      picked("BT_backup/orphan.torrent"),
      resume,
      queue,
      magnet,
    ]),
    {
      torrents: [
        { id: "ab", resume, torrent },
        { id: "cd", resume: magnet, torrent: null },
      ],
      queue,
    },
  );
});

test("a queue file is taken from the folder the torrents are in", () => {
  const found = pairFiles([
    picked("data/other/queue"),
    ...folder("a"),
    picked("BT_backup/a.torrent"),
  ]);
  assert.equal(found.queue, null);
});

test("each file has its own limit", () => {
  const files = (resume: number, torrent: number) => ({
    id: "a",
    resume: picked("a.fastresume", resume),
    torrent: picked("a.torrent", torrent),
  });
  assert.equal(overLimit(files(RESUME_FILE_MAX, TORRENT_FILE_MAX)), false);
  assert.equal(overLimit(files(RESUME_FILE_MAX + 1, 1)), true);
  assert.equal(overLimit(files(1, TORRENT_FILE_MAX + 1)), true);
});

test("the queue's order comes first and the rest follows by name", () => {
  const rows = [
    { id: "a", answer: answer("a", { name: "Zebra" }) },
    { id: "b", answer: answer("b", { name: "disk 10" }) },
    { id: "c", answer: null },
    { id: "d", answer: answer("d", { name: "disk 2" }) },
  ];
  assert.deepEqual(importOrder(rows, ["gone", "C", "a"]), ["c", "a", "d", "b"]);
});

test("only a torrent with a usable path that is not here can be selected", () => {
  assert.equal(isSelectable(row()), true);
  assert.equal(isSelected(row()), true);
  assert.equal(isSelected(row({ deselected: true })), false);
  for (const over of [
    { pathState: "MISSING" },
    { pathState: "NOT_A_FOLDER" },
    { pathState: "NOT_MAPPED" },
    { alreadyHere: true },
    { outcome: "ADDED" },
    { outcome: "ALREADY_HERE" },
    { refusal: "NAME_TAKEN" },
  ] satisfies Partial<TorrentAnswer>[]) {
    const other = row({ answer: answer("a", over) });
    assert.equal(isSelectable(other), false, JSON.stringify(over));
  }
  assert.equal(isSelectable(row({ answer: null })), false);
  assert.equal(isSelectable(row({ state: "WAITING" })), false);
  const refused = row({
    answer: answer("a", { outcome: "REFUSED", refusal: "RENAME_FAILED" }),
  });
  assert.equal(isSelectable(refused), true);
});

test("a map change affects the paths under the pairs that changed", () => {
  const data = { from: "/data", to: "/mnt/data" };
  const other = { from: "D:\\Torrents\\", to: "/mnt/d" };
  const added = pathAffected([data], [data, other]);
  assert.equal(added("D:/torrents/linux"), true);
  assert.equal(added("D:\\Torrents"), true);
  assert.equal(added("D:\\Torrents2"), false);
  assert.equal(added("/data/x"), false);
  assert.equal(added(null), false);
  assert.equal(pathAffected([data], [])("/data/x"), true);
  assert.equal(
    pathAffected([data], [{ ...data, to: "/elsewhere" }])("/data"),
    true,
  );
  assert.equal(pathAffected([], [{ from: "/", to: "/mnt" }])("/data"), true);
  assert.equal(pathAffected([data], [data])("/data"), false);
});

test("a page is at most a hundred rows", () => {
  const items = Array.from({ length: 250 }, (_, index) => index);
  assert.equal(pageCountOf(0), 1);
  assert.equal(pageCountOf(100), 1);
  assert.equal(pageCountOf(250), 3);
  assert.equal(pageOf(items, 0).length, 100);
  assert.deepEqual(pageOf(items, 2), items.slice(200));
});

test("every code this screen can meet has a sentence, and another shows as itself", () => {
  for (const code of TORRENT_IMPORT_CODES) {
    if (code !== "TORRENTS_DISABLED") {
      assert.ok(nextEn[refusalKey(code)], code);
    }
  }
  for (const code of [...TORRENT_IMPORT_CODES, ...ACCESS_CODES]) {
    assert.notEqual(importCodeText(englishTranslate, code), code);
  }
  assert.equal(importCodeText(englishTranslate, "NEW_CODE"), "NEW_CODE");
  assert.equal(
    failureText(englishTranslate, failureOf(500, { error: "text" })),
    "Request failed with status 500",
  );
  assert.deepEqual(failureOf(403, { code: "FORBIDDEN" }), {
    kind: "CODE",
    code: "FORBIDDEN",
  });
});

test("the request goes before the files, and a magnet sends no torrent file", () => {
  const files = {
    id: "a",
    resume: picked("a.fastresume"),
    torrent: picked("a.torrent"),
  };
  const savePaths = {
    defaultSavePath: "/a",
    categories: [{ name: "tv", savePath: null }],
  };
  const map = [{ from: "/a", to: "/b" }];
  const form = torrentForm(files, "preview", map, savePaths);
  assert.deepEqual([...form.keys()], ["request", "resume", "torrent"]);
  assert.deepEqual(JSON.parse(String(form.get("request"))), {
    mode: "preview",
    pathMap: map,
    savePaths,
  });
  assert.deepEqual(
    [...torrentForm({ ...files, torrent: null }, "apply", [], null).keys()],
    ["request", "resume"],
  );
});

test("a file that went since it was picked is told apart from a lost connection", async () => {
  const sender = createImportSender(() => Promise.reject(new Error("failed")));
  const signal = new AbortController().signal;
  const files = { id: "a", resume: picked("a.fastresume"), torrent: null };
  assert.deepEqual(await sender.torrent(files, "preview", [], null, signal), {
    kind: "FAILED",
    failure: { kind: "NETWORK" },
  });
  Object.defineProperty(files.resume, "slice", {
    value: () => ({ arrayBuffer: () => Promise.reject(new Error("gone")) }),
  });
  assert.deepEqual(await sender.torrent(files, "preview", [], null, signal), {
    kind: "FAILED",
    failure: { kind: "FILE_UNREADABLE" },
  });
});

test("no more than the limit is under way, and a hidden page starts nothing", async () => {
  let shown = true;
  let changed = () => {};
  const waiting: (() => void)[] = [];
  const started: number[] = [];
  const done = runLimited(
    [1, 2, 3, 4, 5],
    2,
    (item) => {
      started.push(item);
      return new Promise<void>((resolve) => waiting.push(resolve));
    },
    {
      signal: new AbortController().signal,
      visibility: {
        visible: () => shown,
        subscribe: (onChange) => {
          changed = onChange;
          return () => {};
        },
      },
    },
  );
  assert.deepEqual(started, [1, 2]);
  waiting.shift()!();
  await settled();
  assert.deepEqual(started, [1, 2, 3]);
  shown = false;
  waiting.shift()!();
  waiting.shift()!();
  await settled();
  assert.deepEqual(started, [1, 2, 3]);
  shown = true;
  changed();
  assert.deepEqual(started, [1, 2, 3, 4, 5]);
  waiting.forEach((finish) => finish());
  await done;
});

test("an aborted run starts nothing more", async () => {
  const controller = new AbortController();
  const started: number[] = [];
  let finish = () => {};
  const done = runLimited(
    [1, 2],
    1,
    (item) => {
      started.push(item);
      return new Promise<void>((resolve) => (finish = resolve));
    },
    { signal: controller.signal, visibility: visible },
  );
  controller.abort();
  finish();
  await done;
  assert.deepEqual(started, [1]);
});

test("previews go four at a time, and imports one at a time in queue order", async () => {
  const { sender, requests, next } = heldSender({
    kind: "ANSWER",
    answer: ["e", "b"],
  });
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load([
    ...folder("a", "b", "c", "d", "e"),
    picked("BT_backup/queue"),
  ]);
  const previewed = torrents.preview();
  assert.equal(requests.length, 4);
  while (requests.length > 0) {
    assert.ok(requests.length <= 4);
    assert.equal((await next()).mode, "preview");
  }
  await previewed;
  assert.equal(torrents.view().totals.selected, 5);
  torrents.select("c", false);

  const imported = torrents.importSelected();
  const order: string[] = [];
  while (requests.length > 0) {
    assert.equal(requests.length, 1);
    const { id, mode } = requests[0]!;
    assert.equal(mode, "apply");
    order.push(id);
    await next({
      kind: "ANSWER",
      answer: answer(id, { outcome: "ADDED", jobId: 1 }),
    });
  }
  await imported;
  assert.deepEqual(order, ["e", "b", "a", "d"]);
  const { phase, totals } = torrents.view();
  assert.equal(phase, "IDLE");
  assert.equal(totals.added, 4);
  assert.equal(totals.selectable, 1);
  assert.equal(totals.selected, 0);
});

test("stopping aborts what is under way and keeps what was found", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b"));
  void torrents.preview();
  await next();
  const late = requests[0]!;
  torrents.stop();
  assert.equal(late.signal.aborted, true);
  await next();
  const { phase, rows, totals } = torrents.view();
  assert.equal(phase, "IDLE");
  assert.deepEqual(
    rows.map(({ id, state }) => [id, state]),
    [
      ["a", "SETTLED"],
      ["b", "WAITING"],
    ],
  );
  assert.equal(totals.states.USABLE, 1);
});

test("a map change previews again only the rows it can move", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b"));
  const previewed = torrents.preview();
  await next({
    kind: "ANSWER",
    answer: answer("a", { sourcePath: "/one/x", pathState: "NOT_MAPPED" }),
  });
  await next({
    kind: "ANSWER",
    answer: answer("b", { sourcePath: "/two/x" }),
  });
  await previewed;
  const map = [{ from: "/one", to: "/data" }];
  const again = torrents.setPathMap(
    [...map, { from: "/two", to: "" }],
    "POSIX",
  );
  assert.deepEqual(
    requests.map(({ id, pathMap }) => [id, pathMap]),
    [["a", map]],
  );
  await next();
  await again;
  assert.equal(torrents.view().totals.states.NOT_MAPPED, 0);
  await torrents.setPathMap(map, "POSIX");
  assert.equal(requests.length, 0);
});

test("a map change previews again a row whose final path it can move", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a"));
  const previewed = torrents.preview();
  await next({
    kind: "ANSWER",
    answer: answer("a", {
      sourcePath: "/one/x",
      finalState: "MOVES",
      finalSourcePath: "/two/x",
      refusal: "FINAL_NOT_MAPPED",
    }),
  });
  await previewed;
  assert.equal(torrents.view().totals.refused, 1);
  const again = torrents.setPathMap([{ from: "/two", to: "/data" }], "POSIX");
  assert.deepEqual(
    requests.map(({ id }) => id),
    ["a"],
  );
  await next();
  await again;
  assert.equal(torrents.view().totals.refused, 0);
});

test("new save paths preview again the torrents they place", async () => {
  const { sender, requests, next } = heldSender();
  const first: SavePaths = { defaultSavePath: "/a", categories: [] };
  const torrents = createTorrentImport({
    sender,
    visibility: visible,
    savePaths: first,
  });
  await torrents.load(folder("a", "b"));
  const previewed = torrents.preview();
  assert.deepEqual(
    requests.map(({ savePaths }) => savePaths),
    [first, first],
  );
  await next({
    kind: "ANSWER",
    answer: answer("a", { autoManaged: true, finalState: "NOT_KNOWN" }),
  });
  await next();
  await previewed;
  await torrents.setSavePaths({ ...first });
  assert.equal(requests.length, 0);
  const second: SavePaths = { ...first, defaultSavePath: "/b" };
  const again = torrents.setSavePaths(second);
  assert.deepEqual(
    requests.map(({ id, savePaths }) => [id, savePaths]),
    [["a", second]],
  );
  await next();
  await again;
});

test("an import begins with the pairs it is given, and an edit replaces them", async () => {
  const { sender, requests, next } = heldSender();
  const first = [{ from: "/downloads", to: "/data" }];
  const torrents = createTorrentImport({
    sender,
    visibility: visible,
    pathMap: first,
  });
  await torrents.load(folder("a"));
  const previewed = torrents.preview();
  assert.deepEqual(
    requests.map(({ pathMap }) => pathMap),
    [first],
  );
  await next();
  await previewed;
  // A row left as it was asks nothing again.
  await torrents.setPathMap(
    first.map((pair, key) => ({ ...pair, key })),
    "POSIX",
  );
  assert.equal(requests.length, 0);
  const again = torrents.setPathMap([], "POSIX");
  assert.deepEqual(
    requests.map(({ pathMap }) => pathMap),
    [[]],
  );
  await next();
  await again;
});

test("the second line says where the files go, or that it is not known", () => {
  const line = (over: Partial<TorrentAnswer>) =>
    finalPathLine(englishTranslate, answer("a", over));
  assert.equal(line({}), null);
  assert.equal(line({ finalState: "NOT_KNOWN" }), "Final folder not known");
  const moves = { finalState: "MOVES", finalSourcePath: "/tv" } as const;
  assert.equal(line(moves), "→ /tv");
  assert.equal(line({ ...moves, finalMappedPath: "/data/tv" }), "→ /data/tv");
});

test("a map change during a preview sends what was under way again, with the rest", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b", "c", "d", "e", "f"));
  void torrents.preview();
  await next();
  const old = [...requests];
  requests.length = 0;
  const again = torrents.setPathMap([{ from: "/one", to: "/data" }], "POSIX");
  assert.ok(old.every(({ signal }) => signal.aborted));
  const sent: string[] = [];
  while (requests.length > 0) {
    assert.equal(requests[0]!.pathMap.length, 1);
    sent.push((await next()).id);
  }
  await again;
  assert.deepEqual(sent, ["b", "c", "d", "e", "f"]);
});

test("a refusal of one file leaves the rest going, and one of the caller ends the run", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b", "c", "d", "e", "f"));
  const previewed = torrents.preview();
  const invalid = { kind: "CODE", code: "TORRENT_IMPORT_INVALID" } as const;
  await next({ kind: "FAILED", failure: invalid });
  assert.equal(requests.length, 4);
  assert.equal(torrents.view().totals.failed, 1);
  const refused = { kind: "CODE", code: "FORBIDDEN" } as const;
  await next({ kind: "FAILED", failure: refused });
  const { phase, failure, totals, rows } = torrents.view();
  assert.equal(phase, "IDLE");
  assert.deepEqual(failure, refused);
  assert.equal(totals.failed, 1);
  assert.equal(rows.filter(({ state }) => state === "WAITING").length, 5);
  while (requests.length > 0) await next();
  await previewed;
  assert.equal(torrents.view().totals.states.USABLE, 0);
});

test("a file over its limit is refused here and never sent", async () => {
  const { sender, requests } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load([picked("BT_backup/a.fastresume", RESUME_FILE_MAX + 1)]);
  await torrents.preview();
  assert.equal(requests.length, 0);
  assert.deepEqual(torrents.view().rows[0]!.failure, {
    kind: "CODE",
    code: "TORRENT_IMPORT_TOO_LARGE",
  });
});

/** The source of one of the daemon's items, from its first words to its end. */
function itemOf(signature: string): string {
  const source = readFileSync(
    new URL(
      "../../../server/app/weaver/src/http/torrent_import.rs",
      import.meta.url,
    ),
    "utf8",
  );
  const start = source.indexOf(signature);
  assert.notEqual(start, -1, signature);
  return source.slice(start, source.indexOf("\n}", start));
}

test("each refusal of a torrent the daemon names has a sentence", () => {
  // Torrents turned off answer with the code of their protocol.
  const off = serverCodes("DisabledCode").get("Torrents");
  assert.ok(off, "the code of torrents turned off was not found");
  const refusals = [
    ...itemOf("impl NotImportedCode {").matchAll(/=> "([A-Z0-9_]+)"/g),
  ].map((match) => match[1]!);
  assert.deepEqual([...refusals, off].sort(), [...IMPORT_REFUSALS].sort());
  for (const refusal of IMPORT_REFUSALS) {
    assert.notEqual(importRefusalText(englishTranslate, refusal), refusal);
  }
});

test("files that cannot be read say what is wrong with them", () => {
  // A file over its limit is refused with a code of its own.
  // Each reason is spelled as its variant, or as the name given above it.
  const reasons = [
    ...itemOf("enum InvalidReason {").matchAll(
      /^ {4}(?:#\[serde\(rename = "([A-Z0-9_]+)"\)\]\n {4})?([A-Z]\w+),$/gm,
    ),
  ].map(
    ([, given, variant]) =>
      given ?? variant!.replace(/(?<!^)([A-Z])/g, "_$1").toUpperCase(),
  );
  assert.deepEqual(
    reasons.sort(),
    [...TORRENT_INVALID_REASONS, "TOO_LARGE"].sort(),
  );
  const code = "TORRENT_IMPORT_INVALID";
  const shown = (reason: string) =>
    failureText(englishTranslate, failureOf(400, { code, reason }));
  for (const reason of TORRENT_INVALID_REASONS) {
    const sentence = nextEn[`next.torrentImport.invalid.${reason}`];
    assert.ok(sentence, reason);
    assert.equal(shown(reason), sentence);
  }
  assert.equal(shown("NOT_KNOWN_HERE"), nextEn[refusalKey(code)]);
});

test("a preview that would be refused is counted and not imported", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b"));
  const previewed = torrents.preview();
  await next({
    kind: "ANSWER",
    answer: answer("a", { refusal: "SHARED_FILE" }),
  });
  await next();
  await previewed;
  const { totals } = torrents.view();
  assert.equal(totals.refused, 1);
  assert.equal(totals.selected, 1);
  void torrents.importSelected();
  assert.deepEqual(
    requests.map(({ id }) => id),
    ["b"],
  );
  torrents.stop();
});

test("a queue file over its limit is refused here and never sent", async () => {
  let sent = 0;
  const sender: ImportSender = {
    ...heldSender().sender,
    queue: () => {
      sent += 1;
      return Promise.resolve({ kind: "ANSWER", answer: [] });
    },
  };
  const torrents = createTorrentImport({ sender, visibility: visible });
  const queue = (size: number) => picked("BT_backup/queue", size);
  await torrents.load([...folder("a"), queue(QUEUE_FILE_MAX + 1)]);
  assert.equal(sent, 0);
  assert.equal(torrents.view().total, 1);
  assert.deepEqual(torrents.view().failure, {
    kind: "CODE",
    code: "TORRENT_IMPORT_TOO_LARGE",
  });
  await torrents.load([...folder("a"), queue(QUEUE_FILE_MAX)]);
  assert.equal(sent, 1);
  assert.equal(torrents.view().failure, null);
});

test("torrents turned off end the run", async () => {
  const { sender, requests, next } = heldSender();
  const torrents = createTorrentImport({ sender, visibility: visible });
  await torrents.load(folder("a", "b", "c", "d", "e"));
  void torrents.preview();
  const off = { kind: "CODE", code: "TORRENTS_DISABLED" } as const;
  await next({ kind: "FAILED", failure: off });
  assert.equal(torrents.view().phase, "IDLE");
  assert.deepEqual(torrents.view().failure, off);
  assert.ok(requests.every(({ signal }) => signal.aborted));
});

function memoryStorage(held: Record<string, string> = {}): () => Storage {
  const storage = {
    getItem: (key: string) => held[key] ?? null,
    setItem: (key: string, value: string) => {
      held[key] = value;
    },
    removeItem: (key: string) => {
      delete held[key];
    },
  };
  return () => storage as Storage;
}

test("the path mapping is kept for the next visit, and anything else in storage is none", () => {
  const storage = memoryStorage();
  assert.deepEqual(keptPathMap(storage), []);

  keepPathMap(
    [
      { from: "/downloads", to: "/mnt/data" },
      { from: "", to: "" },
      { from: "D:\\Torrents", to: "" },
    ],
    storage,
  );
  assert.deepEqual(keptPathMap(storage), [
    { from: "/downloads", to: "/mnt/data" },
    { from: "D:\\Torrents", to: "" },
  ]);

  keepPathMap([{ from: "", to: "" }], storage);
  assert.deepEqual(keptPathMap(storage), []);

  const KEY = "weaver.torrentImport.pathMap";
  for (const foreign of [
    "not json",
    '{"from":"/a","to":"/b"}',
    '[["/a"]]',
    '[["/a",7]]',
    JSON.stringify([["/a", "x".repeat(4097)]]),
    JSON.stringify(Array.from({ length: 65 }, () => ["/a", "/b"])),
  ]) {
    assert.deepEqual(
      keptPathMap(memoryStorage({ [KEY]: foreign })),
      [],
      foreign,
    );
  }

  const blocked = () => {
    throw new Error("blocked");
  };
  assert.deepEqual(keptPathMap(blocked), []);
  keepPathMap([{ from: "/a", to: "/b" }], blocked);
});

test("a path pair the daemon would refuse is found on its side, and not sent", () => {
  const problem = (from: string, to: string) =>
    pairProblem({ from, to }, "POSIX");
  assert.equal(problem("", ""), null);
  for (const from of [
    "/downloads",
    "/",
    "d:",
    "D:\\Torrents",
    "D:/Torrents",
    "\\\\nas\\media",
    "/a..b",
  ]) {
    assert.equal(problem(from, "/data"), null, from);
  }
  for (const from of [
    "",
    "downloads",
    " /downloads",
    "D:Torrents",
    "/downloads/../etc",
    "/downloads\\..\\etc",
  ]) {
    assert.equal(problem(from, "/data"), "FROM", from);
  }
  for (const to of ["", "data", "/data/../etc", "D:\\data", " /data"]) {
    assert.equal(problem("/downloads", to), "TO", to);
  }
  assert.deepEqual(
    sentPairs(
      [
        { from: "", to: "" },
        { from: "/a", to: "b" },
        { from: "/c", to: "/d" },
      ],
      "POSIX",
    ),
    [{ from: "/c", to: "/d" }],
  );
});

test("a path on this server is judged as its own system writes it", () => {
  const problem = (to: string, style: "POSIX" | "WINDOWS" | null) =>
    pairProblem({ from: "/downloads", to }, style);
  for (const to of ["D:\\data", "d:/data", "\\\\nas\\media"]) {
    assert.equal(problem(to, "WINDOWS"), null, to);
    assert.equal(problem(to, null), null, to);
  }
  for (const to of ["/data", "D:", "D:data", "D:\\data\\..\\etc"]) {
    assert.equal(problem(to, "WINDOWS"), "TO", to);
  }
  assert.equal(problem("/data", null), null);
  assert.equal(problem("data", null), "TO");
});
