// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  badUrlLines,
  EMPTY_LAYER,
  EMPTY_TORRENT_DRAFT,
  offeredKinds,
  parseTrackerTiers,
  postingSettled,
  TORRENT_PIECE_SIZES,
  torrentDraftReady,
  torrentInput,
  uploadStatusKey,
  uploadTorrentPath,
  numberText,
  parsePostingNumber,
  planEmptyText,
  planFoldersText,
  POSTING_NUMBER_BOUNDS,
  postingAbilities,
  listedJobKinds,
  newJobKinds,
  recoveryShare,
  refusedNumbers,
  type PostingSettingsLayer,
} from "../src/next/features/posting/data.ts";
import { postingRefusal } from "../src/next/features/posting/refusal.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";

const layer = (set: Partial<PostingSettingsLayer>): PostingSettingsLayer => ({
  ...EMPTY_LAYER,
  ...set,
});

test("each scope gets the posting actions its API guards allow", () => {
  assert.deepEqual(postingAbilities("READ"), { control: false, admin: false });
  assert.deepEqual(postingAbilities("CONTROL"), {
    control: true,
    admin: false,
  });
  assert.deepEqual(postingAbilities("ADMIN"), { control: true, admin: true });
  // Until the scope is read, nothing that changes a job or a setting.
  assert.deepEqual(postingAbilities(undefined), {
    control: false,
    admin: false,
  });
});

test("a new job needs posting or torrents on and a key that may make a job", () => {
  const kinds = (scope: string, usenet: boolean, torrent = false) =>
    newJobKinds({ usenet, torrent }, postingAbilities(scope));
  assert.deepEqual(kinds("READ", true), []);
  assert.deepEqual(kinds("CONTROL", true), ["USENET"]);
  assert.deepEqual(kinds("CONTROL", false), []);
  assert.deepEqual(kinds("CONTROL", false, true), ["TORRENT"]);
  assert.deepEqual(kinds("READ", false, true), []);
  assert.deepEqual(kinds("ADMIN", true, true), ["USENET", "TORRENT"]);
});

test("Usenet is listed while posting is off, so choosing it can turn it on", () => {
  const listed = (
    scope: string,
    usenet: boolean,
    torrent: boolean,
    available: boolean,
  ) => listedJobKinds({ usenet, torrent }, postingAbilities(scope), available);
  assert.deepEqual(listed("CONTROL", false, true, true), ["USENET", "TORRENT"]);
  assert.deepEqual(listed("CONTROL", false, false, true), ["USENET"]);
  // The Android app's server has no uploads: nothing to turn on.
  assert.deepEqual(listed("CONTROL", false, true, false), ["TORRENT"]);
  assert.deepEqual(listed("READ", false, true, true), []);
});

test("each kind whose switch is on is offered, Usenet first", () => {
  assert.deepEqual(offeredKinds({ usenet: true, torrent: true }), [
    "USENET",
    "TORRENT",
  ]);
  assert.deepEqual(offeredKinds({ usenet: false, torrent: true }), ["TORRENT"]);
  assert.deepEqual(offeredKinds({ usenet: false, torrent: false }), []);
});

test("tracker tiers are lines, a blank line between tiers", () => {
  assert.deepEqual(parseTrackerTiers(""), []);
  assert.deepEqual(
    parseTrackerTiers(
      "\n https://a.test/announce \nhttps://b.test/announce\n\n\n\r\nudp://c.test:80\n\n",
    ),
    [
      ["https://a.test/announce", "https://b.test/announce"],
      ["udp://c.test:80"],
    ],
  );
});

test("a private torrent keeps WebSocket trackers in their tiers", () => {
  const trackers = "wss://first.example/announce\n\nws://second.example:80";
  assert.deepEqual(badUrlLines(trackers), []);
  assert.deepEqual(
    torrentInput({ ...EMPTY_TORRENT_DRAFT, private: true, trackers }).trackers,
    [["wss://first.example/announce"], ["ws://second.example:80"]],
  );
});

test("a torrent job input sends only what the draft sets", () => {
  assert.deepEqual(
    torrentInput({ ...EMPTY_TORRENT_DRAFT, sourcePath: " /data/show " }),
    {
      sourcePath: "/data/show",
      format: "HYBRID",
      private: false,
      ignoreDotfiles: true,
      startSeeding: true,
    },
  );
  assert.deepEqual(
    torrentInput({
      ...EMPTY_TORRENT_DRAFT,
      sourcePath: "/d",
      format: "V1",
      pieceLength: 65_536,
      private: true,
      trackers: "https://a.test/announce",
      webSeeds: " https://s.test/f \n",
      comment: " made ",
      source: "TRK",
    }),
    {
      sourcePath: "/d",
      format: "V1",
      pieceLength: 65_536,
      private: true,
      ignoreDotfiles: true,
      startSeeding: true,
      trackers: [["https://a.test/announce"]],
      webSeeds: ["https://s.test/f"],
      comment: "made",
      source: "TRK",
    },
  );
  assert.equal(torrentDraftReady(EMPTY_TORRENT_DRAFT), false);
  assert.equal(
    torrentDraftReady({ ...EMPTY_TORRENT_DRAFT, sourcePath: "/d" }),
    true,
  );
});

test("piece sizes run from 16 KiB to 128 MiB in powers of two", () => {
  assert.equal(TORRENT_PIECE_SIZES[0], 16_384);
  assert.equal(TORRENT_PIECE_SIZES.at(-1), 128 * 1024 * 1024);
  assert.equal(TORRENT_PIECE_SIZES.length, 14);
});

test("a torrent job's Preparing reads as hashing", () => {
  assert.equal(
    uploadStatusKey("TORRENT", "PREPARING"),
    "next.posting.status.HASHING",
  );
  assert.equal(
    uploadStatusKey("USENET", "PREPARING"),
    "next.posting.status.PREPARING",
  );
  assert.equal(
    uploadStatusKey("TORRENT", "CREATED"),
    "next.posting.status.CREATED",
  );
  assert.equal(postingSettled("CREATED"), true);
  assert.equal(uploadTorrentPath(7), "api/uploads/7/torrent");
});

test("numeric fields hold the server's bounds, inclusive", () => {
  assert.deepEqual(POSTING_NUMBER_BOUNDS, {
    articleBytes: { min: 65_536, max: 1_048_576 },
    lineLength: { min: 64, max: 997 },
    checkDelayMs: { min: 0, max: 3_600_000 },
    recoveryPercent: { min: 1, max: 100 },
    laneCount: { min: 1, max: null },
  });
  const cases: [Parameters<typeof parsePostingNumber>, unknown][] = [
    [["articleBytes", "65536"], { value: 65_536, error: null }],
    [["articleBytes", "1048576"], { value: 1_048_576, error: null }],
    [["articleBytes", "65535"], { value: null, error: "range" }],
    [["articleBytes", "1048577"], { value: null, error: "range" }],
    [["lineLength", "64"], { value: 64, error: null }],
    [["lineLength", "997"], { value: 997, error: null }],
    [["lineLength", "998"], { value: null, error: "range" }],
    [["checkDelayMs", "0"], { value: 0, error: null }],
    [["checkDelayMs", "3600000"], { value: 3_600_000, error: null }],
    [["checkDelayMs", "3600001"], { value: null, error: "range" }],
    [["laneCount", "0"], { value: null, error: "range" }],
    [["laneCount", "1"], { value: 1, error: null }],
    [["laneCount", "4000"], { value: 4000, error: null }],
    [["laneCount", " 12 "], { value: 12, error: null }],
    [["laneCount", ""], { value: null, error: null }],
    [["laneCount", "  "], { value: null, error: null }],
    [["laneCount", "abc"], { value: null, error: "notWhole" }],
    [["laneCount", "1.5"], { value: null, error: "notWhole" }],
    [["laneCount", "-3"], { value: null, error: "notWhole" }],
    [["laneCount", "1e3"], { value: null, error: "notWhole" }],
    [["laneCount", "99999999999999999999"], { value: null, error: "range" }],
  ];
  for (const [args, expected] of cases) {
    assert.deepEqual(parsePostingNumber(...args), expected, args.join(" "));
  }
});

test("a refused number keeps its text and blocks save until fixed or reset", () => {
  const saved = layer({ lineLength: 128 });
  // Typed out of range: the text stays, the layer keeps its value, and the form is refused.
  assert.equal(numberText("lineLength", "2000", 128), "2000");
  assert.deepEqual(refusedNumbers({ lineLength: "2000" }, saved), [
    { field: "lineLength", error: "range" },
  ]);
  assert.deepEqual(refusedNumbers({ laneCount: "x" }, saved), [
    { field: "laneCount", error: "notWhole" },
  ]);
  // Fixed: the text reads as the value the layer now holds.
  assert.equal(numberText("lineLength", "256", 256), "256");
  assert.deepEqual(
    refusedNumbers({ lineLength: "256" }, layer({ lineLength: 256 })),
    [],
  );
  // Reset: nothing typed, the field shows the layer.
  assert.equal(numberText("lineLength", undefined, 128), "128");
  assert.equal(numberText("lineLength", undefined, null), "");
  assert.deepEqual(refusedNumbers({}, saved), []);
  // A value changed elsewhere wins over stale valid text.
  assert.equal(numberText("lineLength", "256", null), "");
});

test("the recovery share is a percentage of the payload", () => {
  assert.equal(recoveryShare(0, 0), null);
  assert.equal(recoveryShare(100, 0), null);
  assert.equal(recoveryShare(0, 1000), "0%");
  assert.equal(recoveryShare(52, 1000), "5.2%");
  assert.equal(recoveryShare(1, 3), "33%");
  assert.equal(recoveryShare(3000, 1000), "300%");
  assert.equal(
    englishTranslate("next.posting.planRecoveryNote", { share: "5.2%" }),
    "The recovery files posted with the job: 5.2% of the payload.",
  );
});

test("empty entries are counted in the singular and the plural", () => {
  const plan = (files: number, dirs: number, packs = false, par3 = false) =>
    planEmptyText(englishTranslate, {
      emptyFileCount: files,
      emptyDirCount: dirs,
      packsEmptyEntries: packs,
      par3RecordsEmptyEntries: par3,
    });
  assert.equal(plan(1, 1), "1 file and 1 folder, not posted");
  assert.equal(plan(2, 0), "2 files and 0 folders, not posted");
  assert.equal(plan(1, 3, true), "1 file and 3 folders, packed in the archive");
  assert.equal(
    plan(1200, 1, false, true),
    "1,200 files and 1 folder, recorded in the PAR3 set",
  );
});

test("a plan says whether its files' folders are kept", () => {
  const text = (filesInFolders: boolean, foldersNotCarried: boolean) =>
    planFoldersText(englishTranslate, { filesInFolders, foldersNotCarried });
  assert.equal(text(false, false), null);
  assert.match(text(true, false) ?? "", /only the recovery set or archive/);
  assert.match(text(true, true) ?? "", /nothing keeps their folders/);
});

test("cancel and remove say what goes and what stays", () => {
  const cancel = englishTranslate("next.posting.cancelBody", { name: "x" });
  assert.match(cancel, /staging files are deleted/);
  assert.match(cancel, /already posted stay on the servers/);
  const remove = englishTranslate("next.posting.removeBody", { name: "x" });
  assert.match(remove, /staging files/);
  assert.match(remove, /already posted stay on the servers/);
});

test("I2P creation keeps ordinary web seeds out and marks the request for server validation", () => {
  const url = "http://" + "a".repeat(52) + ".b32.i2p/announce";
  const trackers = "http://tracker.i2p/announce\n\n" + url;
  assert.deepEqual(badUrlLines(trackers, true), []);
  assert.deepEqual(
    badUrlLines(
      "http://tracker.i2p.example/\nhttp://tracker.i2p@example.org/\nhttp://bad.b32.i2p/\nhttps://tracker.i2p/announce",
      true,
    ),
    [1, 2, 3, 4],
  );
  // UDP trackers on I2P, as the server takes them: a name in any case, a
  // hash in lower case only.
  const hash = "b".repeat(51) + "q";
  assert.deepEqual(
    badUrlLines(
      `udp://tracker.i2p:6969/announce\nudp://Tracker.I2P/\nudp://${hash}.b32.i2p/\nudp://${hash.toUpperCase()}.b32.i2p/\nudp://${hash}.B32.I2P/\nudp://tracker.i2p.example/`,
      true,
    ),
    [4, 5, 6],
  );
  const input = torrentInput({
    ...EMPTY_TORRENT_DRAFT,
    trackers,
    i2pOnly: true,
    webSeeds: "https://example.org/",
  });
  assert.equal(input.i2pOnly, true);
  assert.equal(input.webSeeds, undefined);
  assert.deepEqual(input.trackers, [["http://tracker.i2p/announce"], [url]]);
});

test("a tracker or web seed line that is not a URL is named by its line", () => {
  assert.deepEqual(badUrlLines(""), []);
  assert.deepEqual(
    badUrlLines(
      "udp://tracker.example:1337/announce\n\nmy.tracker\n  \nhttps://t.example/a",
    ),
    [3],
  );
  assert.deepEqual(badUrlLines("files\nhttps://files.example/"), [1]);
});

test("a UDP tracker the route's I2P cannot carry reads by its reason, whatever the daemon's message says", () => {
  const refused = (message: string, reason: string) => ({
    message: `[GraphQL] ${message}`,
    graphQLErrors: [{ message, extensions: { code: "INVALID_INPUT", reason } }],
  });
  for (const message of ["needs the built-in router", "reworded later"]) {
    assert.equal(
      postingRefusal(englishTranslate, refused(message, "I2P_UDP_UNSUPPORTED")),
      nextEn["next.posting.refusal.I2P_UDP_UNSUPPORTED"],
    );
  }
  // A reason with no sentence here keeps the daemon's words.
  assert.equal(
    postingRefusal(englishTranslate, refused("no I2P", "I2P_UNAVAILABLE")),
    "no I2P",
  );
});
