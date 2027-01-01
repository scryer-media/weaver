// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  crossSeedAddedText,
  crossSeedOriginKey,
  crossSeedSourceKindKey,
  crossSeedRefusalText,
  crossSeedSearchNowKey,
  crossSeedSearchRouteKey,
  crossSeedStateKey,
  crossSeedTimingRows,
  crossSeedWouldAddText,
  searchSourceFaultText,
  searchSourceRefusalText,
  searchSourceTestText,
  snatchDecisionKey,
  type CrossSeedOrigin,
  type CrossSeedSourceKind,
  type CrossSeedRefusal,
  type CrossSeedRefusalCode,
  type CrossSeedRefusalReason,
  type CrossSeedSearchNow,
  type CrossSeedSearchRoute,
  type CrossSeedSearchSourceStatus,
  type SnatchDecision,
} from "../src/lib/cross-seeds.ts";
import { formatSize } from "../src/next/data/format.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { englishTranslate } from "./english-translate.ts";

const schema = readFileSync(
  new URL("../../../api/graphql/schema.graphql", import.meta.url),
  "utf8",
);

/** The values the served schema gives an enum. */
function served(name: string): string[] {
  const body = schema.split(`\nenum ${name} {\n`)[1]?.split("\n}")[0];
  assert.ok(body, name);
  return [...body.matchAll(/^\t([A-Z_]+)$/gm)].map((value) => value[1]);
}

const t = (key: string, values: Record<string, unknown> = {}) =>
  ((nextEn as Record<string, string>)[key] ?? key).replace(
    /\{\{(\w+)\}\}/g,
    (_, name: string) => String(values[name]),
  );

const refusal = (over: Partial<CrossSeedRefusal>): CrossSeedRefusal => ({
  code: "NOT_PROVEN",
  reason: "SOURCE_UNCHECKED",
  torrentId: null,
  missingBytes: null,
  contentBytes: null,
  ...over,
});

test("a refusal reads as its code, its reason and the torrent it names", () => {
  assert.equal(
    crossSeedRefusalText(t, formatSize, refusal({ torrentId: 7 })),
    "Files not proven alike · Source needs a recheck · #7",
  );
});

test("a reason that says no more than its code is left out", () => {
  assert.equal(
    crossSeedRefusalText(
      t,
      formatSize,
      refusal({ code: "ALREADY_HELD", reason: "ALREADY_HELD", torrentId: 7 }),
    ),
    "Already here · #7",
  );
  assert.equal(
    crossSeedRefusalText(
      t,
      formatSize,
      refusal({ code: "NOTHING_ALIKE", reason: "NO_FILE_ALIKE" }),
    ),
    "No torrent with such a file",
  );
});

test("a partial match refused says how much is missing, and of what", () => {
  assert.equal(
    crossSeedRefusalText(
      t,
      formatSize,
      refusal({
        code: "NO_MATCH",
        reason: "TOO_MUCH_MISSING",
        torrentId: 7,
        missingBytes: 3072,
        contentBytes: 102400,
      }),
    ),
    "Files do not match · Too much is missing · 3.0 KB / 100 KB · #7",
  );
  assert.equal(
    crossSeedRefusalText(
      t,
      formatSize,
      refusal({ code: "NOT_PLACED", reason: "SHARED_PIECE", torrentId: 7 }),
    ),
    "Files could not be linked · A missing file shares a piece with a linked one · #7",
  );
});

test("every origin, decision and reason the server names has a text", () => {
  const en = nextEn as Record<string, string>;
  const origins = served("CrossSeedOrigin");
  assert.ok(origins.includes("ANNOUNCE"));
  for (const origin of origins) {
    const key = crossSeedOriginKey(origin as CrossSeedOrigin);
    assert.ok(en[key], origin);
  }
  for (const kind of served("CrossSeedSourceKind")) {
    assert.ok(en[crossSeedSourceKindKey(kind as CrossSeedSourceKind)], kind);
  }
  for (const decision of served("CrossSeedSnatchDecision")) {
    const key = snatchDecisionKey(decision as SnatchDecision);
    assert.ok(en[key], decision);
  }
  for (const reason of served("CrossSeedRefusalReason")) {
    const text = crossSeedRefusalText(
      t,
      formatSize,
      refusal({ reason: reason as CrossSeedRefusalReason }),
    );
    assert.ok(!text.includes("next.") && !text.includes("undefined"), reason);
  }
  for (const code of served("CrossSeedRefusalCode")) {
    const text = crossSeedRefusalText(
      t,
      formatSize,
      refusal({ code: code as CrossSeedRefusalCode }),
    );
    assert.ok(!text.includes("next.") && !text.includes("undefined"), code);
  }
});

test("with cross-seeding off, a refusal and a search asked for say so once", () => {
  assert.equal(
    crossSeedRefusalText(
      t,
      formatSize,
      refusal({ code: "CROSS_SEEDING_OFF", reason: "CROSS_SEEDING_OFF" }),
    ),
    "Cross-seeding is off",
  );
  assert.equal(
    t(crossSeedSearchNowKey("CROSS_SEEDING_OFF")),
    "Cross-seeding is off",
  );
});

test("every answer to a search asked for has a text", () => {
  const en = nextEn as Record<string, string>;
  const answers = served("CrossSeedSearchNow");
  assert.ok(answers.includes("STARTED"));
  for (const answer of answers) {
    assert.ok(en[crossSeedSearchNowKey(answer as CrossSeedSearchNow)], answer);
  }
});

test("one a dry run would add says so, and what it would do", () => {
  const would = { sourceKind: "TORRENT", sourceId: 7, bytesLeft: 0 } as const;
  assert.equal(
    crossSeedWouldAddText(t, formatSize, { ...would, start: "SEEDS" }),
    "Dry run: would be a cross-seed of #7",
  );
  assert.equal(
    crossSeedWouldAddText(t, formatSize, {
      ...would,
      start: "WAITS",
      bytesLeft: 2048,
    }),
    "Dry run: would be a cross-seed of #7 · 2.0 KB left, resume it to download",
  );
});

test("one added says what is left of it, and whether it waits", () => {
  const added = {
    sourceKind: "TORRENT" as const,
    sourceId: 7,
    bytesLeft: 2048,
  };
  assert.equal(
    crossSeedAddedText(t, formatSize, {
      ...added,
      start: "SEEDS",
      bytesLeft: 0,
    }),
    "Added as a cross-seed of #7",
  );
  assert.equal(
    crossSeedAddedText(t, formatSize, {
      ...added,
      start: "CHECKS",
      bytesLeft: 0,
    }),
    "Added as a cross-seed of #7 · seeds once checked",
  );
  assert.equal(
    crossSeedAddedText(t, formatSize, { ...added, start: "DOWNLOADS" }),
    "Added as a cross-seed of #7 · 2.0 KB left, downloads once checked",
  );
  assert.equal(
    crossSeedAddedText(t, formatSize, { ...added, start: "WAITS" }),
    "Added as a cross-seed of #7 · 2.0 KB left, resume it to download",
  );
  assert.equal(
    crossSeedAddedText(t, formatSize, {
      ...added,
      sourceKind: "USENET",
      start: "CHECKS",
      bytesLeft: 0,
    }),
    "Added as a cross-seed of #7 · Usenet · seeds once checked",
  );
});

test("a listed cross-seed's state is named as the queue names it", () => {
  assert.equal(crossSeedStateKey("SEEDING"), "status.seeding");
  assert.equal(crossSeedStateKey("STOPPED"), "next.quota.stopped");
  assert.equal(crossSeedStateKey("FILES_MISSING"), "next.torrent.filesMissing");
});

test("a test of a source reads as what it found and until when it is left alone", () => {
  const said = { items: null, httpStatus: null, snoozedUntil: null };
  const at = (time: string) => `<${time}>`;
  assert.equal(
    searchSourceTestText(t, at, { ...said, status: "OK", items: 3 }),
    "Answers · Results: 3",
  );
  assert.equal(
    searchSourceTestText(t, at, {
      ...said,
      status: "HTTP_ERROR",
      httpStatus: 502,
    }),
    "HTTP 502",
  );
  assert.equal(
    searchSourceTestText(t, at, {
      ...said,
      status: "RATE_LIMITED",
      snoozedUntil: "9",
    }),
    "Too many requests · Paused until <9>",
  );
  for (const status of served("CrossSeedSearchSourceStatus")) {
    const text = searchSourceTestText(t, at, {
      ...said,
      status: status as CrossSeedSearchSourceStatus,
    });
    assert.ok(!text.includes("next.") && !text.includes("undefined"), status);
  }
  assert.equal(
    searchSourceTestText(t, at, { ...said, status: "SECRET_MISSING" }),
    "No secret for {key}",
  );
});

test("a source's last fault reads as what it was and when", () => {
  const at = (time: string) => `<${time}>`;
  assert.equal(
    searchSourceFaultText(t, at, {
      status: "HTTP_ERROR",
      httpStatus: 502,
      at: "9",
    }),
    "HTTP 502 · <9>",
  );
  assert.equal(
    searchSourceFaultText(t, at, {
      status: "UNREAD",
      httpStatus: null,
      at: "9",
    }),
    "Answer could not be read · <9>",
  );
});

test("every state of the search route has a text", () => {
  const en = nextEn as Record<string, string>;
  for (const route of served("CrossSeedSearchRoute")) {
    const key = crossSeedSearchRouteKey(route as CrossSeedSearchRoute);
    assert.ok(en[key], route);
  }
});

test("a source not saved says why by its reason, and else by its code", () => {
  const refused = (extensions: Record<string, unknown>) =>
    searchSourceRefusalText(t, {
      message: "the daemon's",
      graphQLErrors: [{ message: "the daemon's own words", extensions }],
    });
  assert.equal(
    refused({ code: "INVALID_INPUT", reason: "QUERY_MISSING" }),
    "The request does not hold {query}",
  );
  assert.equal(
    refused({
      code: "INVALID_INPUT",
      reason: "SECRET_UNKNOWN",
      name: "Tracker key",
    }),
    "Unknown secret: Tracker key",
  );
  assert.equal(
    refused({ code: "INVALID_INPUT", reason: "SECRET_UNKNOWN" }),
    "This secret no longer exists.",
  );
  for (const [reason, text] of [
    ["I2P_HOST_OFF_I2P", "I2P address on a route without I2P"],
    ["OTHER_HOST_ON_I2P", "Not an I2P address, on an I2P route"],
    ["HTTPS_ON_I2P", "I2P address needs http, not https"],
  ])
    assert.equal(refused({ code: "INVALID_INPUT", reason }), text);
  assert.equal(
    refused({ code: "INVALID_INPUT", reason: "PLACEHOLDER_UNKNOWN" }),
    "Only {query}, {secret:…} and {key} may stand in braces",
  );
  assert.equal(
    refused({ code: "INVALID_INPUT", reason: "toString" }),
    "the daemon's own words",
  );
});

test("the queue and history are read in the category a job is stored in", () => {
  // `category` of either is what an app that watches one is told.
  for (const [file, rows] of [
    ["../src/graphql/queries.ts", 4],
    ["../src/next/data/queries.ts", 1],
  ] as const) {
    const text = readFileSync(new URL(file, import.meta.url), "utf8");
    const read = [
      ...text.matchAll(
        /^( *)(?:fragment \w+ on (?:Queue|History)Item|items) \{\n([\s\S]*?)\n\1\}$/gm,
      ),
    ].map((row) => row[2].split("\n").map((line) => line.trim()));
    const stored = read.filter((row) =>
      row.includes("category: storedCategory"),
    );
    assert.equal(stored.length, rows, file);
    assert.ok(!read.some((row) => row.includes("category")), file);
  }
});

test("the search timings are shown in their largest whole unit", () => {
  const shown = (spacingSeconds: number, sweepPeriodSeconds: number) =>
    crossSeedTimingRows(englishTranslate, {
      spacingSeconds,
      sweepSearchCount: 400,
      sweepPeriodSeconds,
      searchAgainAfterDays: 3,
      searchedForDays: 14,
    }).map(({ label, value }) => [label, value]);
  assert.deepEqual(shown(30, 86_400), [
    ["Time between requests", "30 seconds"],
    ["Searches per sweep", "400"],
    ["Time between sweeps", "1 d"],
    ["Search again after", "3 d"],
    ["Stop searching after", "14 d"],
  ]);
  assert.equal(shown(30, 43_200)[2]?.[1], "12 h");
  assert.equal(shown(0, 3_601)[0]?.[1], "0 seconds");
  assert.equal(shown(0, 3_601)[2]?.[1], "3601 seconds");
});
