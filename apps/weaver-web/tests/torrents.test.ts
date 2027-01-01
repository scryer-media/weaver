// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { print } from "graphql";
import {
  SAVE_TRACKER_RULE_MUTATION,
  TORRENT_SETTINGS_QUERY,
  TRACKER_RULES_QUERY,
  UPDATE_TORRENT_SETTINGS_MUTATION,
} from "../src/graphql/queries.ts";
import {
  applyTorrentChanges,
  removeOutcome,
  routeExposureText,
  routeReasonText,
  seedingGoalProgress,
  TORRENT_ROUTE_REASONS,
  TORRENT_STATED_REASONS,
  showsSeeding,
  torrentStateLabelKey,
  trackerI2pCauseKey,
  trackerMessage,
  trackerSourceKey,
  type TorrentData,
  type TrackerI2pCause,
  type TorrentSummaryData,
} from "../src/lib/torrents.ts";
import {
  EM_DASH,
  formatDate,
  formatRate,
  formatSize,
} from "../src/next/data/format.ts";
import {
  informationFields,
  trackerInterval,
  transferFields,
  transferNote,
} from "../src/next/features/torrents/general.ts";
import { nextDe } from "../src/next/i18n/de.ts";
import { nextEn } from "../src/next/i18n/en.ts";
import { nextEs } from "../src/next/i18n/es.ts";
import { nextFr } from "../src/next/i18n/fr.ts";
import { nextIt } from "../src/next/i18n/it.ts";
import { nextJa } from "../src/next/i18n/ja.ts";
import { nextKo } from "../src/next/i18n/ko.ts";
import { nextPt } from "../src/next/i18n/pt.ts";
import { nextZh } from "../src/next/i18n/zh.ts";
import { englishTranslate as t } from "./english-translate.ts";

test("WebRTC survives settings and rule reads and saves, STUN stays global", () => {
  for (const operation of [
    TORRENT_SETTINGS_QUERY,
    UPDATE_TORRENT_SETTINGS_MUTATION,
  ]) {
    const fields = print(operation);
    assert.match(fields, /\bwebrtc\b/);
    assert.match(fields, /\bstunServer\b/);
  }
  for (const operation of [TRACKER_RULES_QUERY, SAVE_TRACKER_RULE_MUTATION]) {
    const fields = print(operation);
    assert.match(fields, /\bwebrtc\b/);
    assert.doesNotMatch(fields, /\bstunServer\b/);
  }
});

test("tracker intervals follow the announced schedule and omit missing or stale times", () => {
  const lastAnnounceAt = "2026-01-01T00:00:00Z";
  const nextAnnounceAt = "2026-01-01T00:01:00Z";
  assert.equal(trackerInterval({ lastAnnounceAt, nextAnnounceAt }), "1m");
  assert.equal(trackerInterval({ lastAnnounceAt: null, nextAnnounceAt }), null);
  assert.equal(trackerInterval({ lastAnnounceAt, nextAnnounceAt: null }), null);
  assert.equal(
    trackerInterval({
      lastAnnounceAt: nextAnnounceAt,
      nextAnnounceAt: lastAnnounceAt,
    }),
    null,
  );
});

test("a remove either removed or failed with the daemon's words", () => {
  assert.deepEqual(removeOutcome(undefined), { kind: "removed" });
  const refusal = (code: string, message: string) => ({
    message: `[GraphQL] ${message}`,
    graphQLErrors: [{ message, extensions: { code } }],
  });
  assert.deepEqual(removeOutcome(refusal("NOT_FOUND", "no such torrent")), {
    kind: "failed",
    message: "no such torrent",
  });
  assert.deepEqual(
    removeOutcome({ message: "network down", graphQLErrors: [] }),
    {
      kind: "failed",
      message: "network down",
    },
  );
});

test("the seeding column shows while a torrent seeds or has stopped", () => {
  const at = "2026-12-24T00:00:00Z";
  assert.equal(showsSeeding({ state: "SEEDING", completedAt: at }), true);
  assert.equal(showsSeeding({ state: "STOPPED", completedAt: at }), true);
  for (const state of [
    "QUEUED",
    "FETCHING_METADATA",
    "CHECKING_FILES",
    "DOWNLOADING",
    "STALLED",
    "PAUSED",
  ] as const) {
    assert.equal(showsSeeding({ state, completedAt: at }), false);
  }
});

test("a torrent stopped before it completed does not show as one that seeded", () => {
  assert.equal(showsSeeding({ state: "STOPPED", completedAt: null }), false);
});

const torrent = (overrides: Partial<TorrentData> = {}): TorrentData => ({
  id: 7,
  state: "DOWNLOADING",
  forced: false,
  ratio: 0.5,
  uploadBps: 1024,
  name: "set",
  infohashV1: "ab".repeat(20),
  infohashV2: null,
  stateReason: null,
  stateDetail: null,
  routeReason: null,
  category: null,
  private: true,
  progress: 0.5,
  totalBytes: 4 * 1024 * 1024,
  haveBytes: 2 * 1024 * 1024,
  uploadedBytes: 1024 * 1024,
  downloadedBytes: 2 * 1024 * 1024,
  downloadBps: 2048,
  etaSeconds: 90,
  connectedPeers: 5,
  connectedSeeds: 2,
  connectedLeechers: 3,
  maxPeers: 500,
  swarmSeeds: 40,
  swarmLeechers: null,
  reannounceSeconds: 600,
  activeSeconds: 3600,
  downloadAvgBps: 512,
  uploadAvgBps: 256,
  wastedBytes: 16 * 1024,
  lastSeenCompleteAt: null,
  pieceCount: 16,
  pieceSize: 256 * 1024,
  piecesHave: 8,
  createdBy: "maker 1.0",
  metainfoCreatedAt: null,
  comment: null,
  addedAt: "2023-11-14T22:13:20Z",
  completedAt: null,
  savePath: "/complete/set",
  seedingGoalLeft: null,
  seedingOverride: null,
  seedingPolicy: {
    ratioGoal: null,
    seedTimeGoalMinutes: null,
    inactiveGoalMinutes: null,
    mode: "ANY",
    action: "STOP",
    uploadCap: null,
    levels: {
      ratioGoal: "GLOBAL",
      seedTimeGoalMinutes: "GLOBAL",
      inactiveGoalMinutes: "GLOBAL",
      mode: "GLOBAL",
      action: "GLOBAL",
      uploadCap: "GLOBAL",
    },
  },
  trackerRuleName: null,
  unpack: true,
  unpackOverride: null,
  route: null,
  routeConsumerKind: "TORRENT_DEFAULT",
  routeConsumerId: 0,
  crossSeedOf: null,
  crossSeedUsenetJobId: null,
  crossSeedOrigin: null,
  crossSeedSourceKind: null,
  crossSeedLink: null,
  trackers: [],
  ...overrides,
});

const byLabel = (fields: { label: string; value: string }[]) =>
  Object.fromEntries(fields.map((field) => [field.label, field.value]));

test("the transfer section reads as qBittorrent's, with the swarm's totals and averages", () => {
  const fields = transferFields(t, torrent());
  assert.deepEqual(
    fields.map((field) => field.label),
    [
      "Time active",
      "ETA",
      "Connections",
      "Downloaded",
      "Uploaded",
      "Seeds",
      "Download speed",
      "Upload speed",
      "Peers",
      "Wasted",
      "Share ratio",
      "Reannounce in",
      "Last seen complete",
    ],
  );
  const values = byLabel(fields);
  assert.equal(values["Time active"], "1h 0m");
  assert.equal(values["ETA"], "1m");
  assert.equal(values["Connections"], "5 (500 max)");
  assert.equal(values["Seeds"], "2 (40 total)");
  // No tracker counted the leechers.
  assert.equal(values["Peers"], `3 (${EM_DASH} total)`);
  assert.equal(
    values["Download speed"],
    `${formatRate(2048)} (${formatRate(512)} avg.)`,
  );
  assert.equal(values["Wasted"], formatSize(16 * 1024));
  assert.equal(values["Share ratio"], "0.50");
  assert.equal(values["Reannounce in"], "10m");
  assert.equal(values["Last seen complete"], EM_DASH);
  // No session yet, no ETA, no announce due.
  const idle = byLabel(
    transferFields(
      t,
      torrent({ activeSeconds: 0, etaSeconds: null, reannounceSeconds: null }),
    ),
  );
  assert.deepEqual(
    [idle["Time active"], idle["ETA"], idle["Reannounce in"]],
    [EM_DASH, EM_DASH, EM_DASH],
  );
  // A seeding torrent names its seeding time and its current run.
  const seeding = byLabel(
    transferFields(
      t,
      torrent({ seedingSeconds: 1800, consecutiveSeedingSeconds: 600 }),
    ),
  );
  assert.equal(seeding["Time active"], "1h 0m (seeded for 30m, run 10m)");
});

test("the information section names the pieces, the maker and where the torrent is", () => {
  const values = byLabel(
    informationFields(t, torrent({ routeKey: "5e0c" }), "linux images"),
  );
  assert.equal(values["Pieces"], `8/16 × ${formatSize(256 * 1024)}`);
  assert.equal(values["Created by"], "maker 1.0");
  // Dates come as ISO-8601 strings and read as every other date does.
  assert.equal(
    values["Added on"],
    formatDate(Date.parse("2023-11-14T22:13:20Z")),
  );
  assert.equal(values["Created on"], undefined);
  assert.equal(values["Comment"], undefined);
  assert.equal(values["Private"], "Yes");
  assert.equal(values["Info hash v1"], "ab".repeat(20));
  assert.equal(values["Info hash v2"], undefined);
  assert.equal(values["Save path"], "/complete/set");
  // The route goes by its name, never by its id.
  assert.equal(values["Route"], "linux images");
  assert.equal(values["Unpack"], "On");
  const hybrid = byLabel(
    informationFields(t, torrent({ infohashV2: "cd".repeat(32) }), null),
  );
  assert.equal(hybrid["Route"], undefined);
  assert.equal(hybrid["Info hash v2"], "cd".repeat(32));
  // A field the torrent has no value for is left out: a magnet without its metainfo has no pieces yet.
  const magnet = byLabel(
    informationFields(
      t,
      torrent({ pieceCount: null, pieceSize: null, piecesHave: null }),
      null,
    ),
  );
  assert.equal(magnet["Pieces"], undefined);
});

test("a tracker row says whether the torrent or the operator named it", () => {
  assert.equal(t(trackerSourceKey("TORRENT")), "Torrent");
  assert.equal(t(trackerSourceKey("OPERATOR")), "Added");
});

test("a torrent route shows who resolves its names, and whether peers can reach its session", () => {
  const exposure = {
    resolvedBy: "PROXY" as const,
    address: null,
    announcedPort: null,
    inbound: false,
    udpTrackers: false,
    dht: false,
    utp: false,
  };
  assert.equal(
    routeExposureText(t, { resolvedBy: "PROXY", exposure }),
    "Resolved by Proxy · Tracker sees Unknown · Announced port — · Inbound No · UDP trackers No · DHT No · uTP No",
  );
  assert.equal(
    routeExposureText(t, {
      resolvedBy: "HOST",
      exposure: {
        ...exposure,
        resolvedBy: "HOST",
        address: "203.0.113.7",
        announcedPort: 40001,
        inbound: true,
      },
    }),
    "Resolved by Host DNS · Tracker sees 203.0.113.7 · Announced port 40001 · Inbound Yes · UDP trackers No · DHT No · uTP No",
  );
  assert.equal(
    routeExposureText(t, { resolvedBy: "SERVERS", exposure: null }),
    "Resolved by DNS servers",
  );
  assert.equal(
    routeExposureText(t, { resolvedBy: null, exposure: null }),
    EM_DASH,
  );
});

test("every locale renders route reasons and reuses its route refusal wording", () => {
  const faults = ["TORRENT_ROUTE_LEGS", "TORRENT_ROUTE_EXITS"] as const;
  for (const [locale, dictionary] of Object.entries({
    en: nextEn,
    de: nextDe,
    es: nextEs,
    fr: nextFr,
    it: nextIt,
    ja: nextJa,
    ko: nextKo,
    pt: nextPt,
    zh: nextZh,
  })) {
    const translate = (key: string) => {
      const value = dictionary[key];
      assert.ok(value?.trim(), `${locale}: missing ${key}`);
      return value;
    };
    for (const reason of TORRENT_ROUTE_REASONS) {
      assert.ok(routeReasonText(translate, reason).trim());
    }
    for (const reason of faults) {
      assert.equal(
        routeReasonText(translate, reason),
        dictionary[`next.refusal.${reason}`],
      );
      assert.equal(
        dictionary[`next.torrents.routeReason.${reason}`],
        undefined,
      );
    }
  }
  assert.equal(routeReasonText(t, "LEG_DOWN"), "Leg down");
  assert.equal(routeReasonText(t, "LEG_OPEN_FAILED"), "Leg failed to open");
  assert.equal(
    routeReasonText(t, "STATE_DIRECTORY_FAILED"),
    "State directory unavailable",
  );
  assert.equal(
    routeReasonText(t, "LISTEN_PORT_UNAVAILABLE"),
    "Listen port unavailable",
  );
});

test("the transfer section notes its route's reason in each locale, else the server's words", () => {
  for (const [locale, dictionary] of Object.entries({
    en: nextEn,
    de: nextDe,
    es: nextEs,
    fr: nextFr,
    it: nextIt,
    ja: nextJa,
    ko: nextKo,
    pt: nextPt,
    zh: nextZh,
  })) {
    const translate = (key: string) => {
      const value = dictionary[key];
      assert.ok(value?.trim(), `${locale}: missing ${key}`);
      return value;
    };
    for (const reason of TORRENT_ROUTE_REASONS) {
      const key = reason.startsWith("TORRENT_ROUTE_")
        ? `next.refusal.${reason}`
        : `next.torrents.routeReason.${reason}`;
      assert.equal(
        transferNote(
          translate,
          torrent({ state: "STALLED", routeReason: reason }),
        ),
        dictionary[key],
        `${locale}: ${reason}`,
      );
    }
    for (const reason of TORRENT_STATED_REASONS) {
      const key = `next.torrents.stated.${reason}`;
      assert.equal(
        transferNote(
          translate,
          torrent({ state: "STALLED", stateReason: reason }),
        ),
        dictionary[key],
        `${locale}: ${reason}`,
      );
    }
    // A torrent waiting for room on its disk reads as a usenet job waiting for the same does.
    assert.equal(
      dictionary["next.torrents.stated.DISK_SPACE"],
      dictionary["next.status.wait.disk_space"],
      locale,
    );
    // Each code a torrent's job row waits with has words.
    for (const code of [
      "disk_space",
      "disk_full",
      "goal_met",
      "fetch_trackers",
      "fetch_discovery",
      "fetch_waiting",
    ]) {
      translate(`next.status.wait.${code}`);
    }
  }
  assert.equal(
    transferNote(
      t,
      torrent({ state: "STALLED", routeReason: "SESSION_LIMIT" }),
    ),
    "Session limit reached",
  );
  assert.equal(
    transferNote(t, torrent({ state: "STOPPED", stateDetail: "disk gone" })),
    "disk gone",
  );
  assert.equal(
    transferNote(t, torrent({ state: "STALLED", stateReason: "DISK_SPACE" })),
    "Low disk space",
  );
  assert.equal(
    transferNote(t, torrent({ state: "STALLED", stateReason: "DISK_FULL" })),
    "Disk full: seeding only",
  );
  assert.equal(
    transferNote(t, torrent({ state: "STOPPED", stateReason: "GOAL_MET" })),
    "Seeding goal met",
  );
  // Free words that look like a code are shown as they came.
  assert.equal(
    transferNote(t, torrent({ state: "STALLED", stateDetail: "disk_space" })),
    "disk_space",
  );
  assert.equal(transferNote(t, torrent()), undefined);
});

test("a torrentUpdates push lands on the torrents held: whole when full, else what moved", () => {
  const row = (id: number, ratio: number) => ({ id, ratio });
  const full = applyTorrentChanges(undefined, {
    fullUpdate: true,
    torrents: [row(1, 0), row(2, 0)],
    removedIds: [],
  });
  assert.deepEqual([...full.values()], [row(1, 0), row(2, 0)]);
  const moved = applyTorrentChanges(full, {
    fullUpdate: false,
    torrents: [row(2, 1)],
    removedIds: [1],
  });
  assert.deepEqual([...moved.values()], [row(2, 1)]);
  assert.deepEqual([...full.values()], [row(1, 0), row(2, 0)]);
  const again = applyTorrentChanges(moved, {
    fullUpdate: true,
    torrents: [row(3, 0)],
    removedIds: [],
  });
  assert.deepEqual([...again.values()], [row(3, 0)]);
});

test("a torrent starting from what was saved, one needing a certificate and one missing its files name their own state", () => {
  assert.equal(
    torrentStateLabelKey("CHECKING_RESUME_DATA"),
    "next.torrent.checkingResumeData",
  );
  assert.equal(
    torrentStateLabelKey("NEEDS_CERTIFICATE"),
    "next.torrent.needsCertificate",
  );
  assert.equal(
    torrentStateLabelKey("FILES_MISSING"),
    "next.torrent.filesMissing",
  );
  assert.equal(t("next.torrent.filesMissing"), "Files missing");
  assert.equal(torrentStateLabelKey("QUEUED"), null);
  assert.equal(torrentStateLabelKey(undefined), null);
  assert.equal(t("next.torrent.checkingResumeData"), "Checking resume data");
  for (const [locale, dictionary] of Object.entries({
    en: nextEn,
    de: nextDe,
    es: nextEs,
    fr: nextFr,
    it: nextIt,
    ja: nextJa,
    ko: nextKo,
    pt: nextPt,
    zh: nextZh,
  })) {
    assert.ok(dictionary["next.torrent.checkingResumeData"], locale);
    assert.ok(dictionary["next.torrent.filesMissing"], locale);
  }
});

test("a seeding torrent's goals read as how far it has come, by the seconds its terms count", () => {
  const torrent = (
    over: Partial<TorrentSummaryData>,
    policy: Partial<TorrentSummaryData["seedingPolicy"]>,
  ): TorrentSummaryData => ({
    id: 1,
    state: "SEEDING",
    forced: false,
    ratio: 0.5,
    uploadBps: 0,
    seedingGoalLeft: null,
    seedingSeconds: 7200,
    consecutiveSeedingSeconds: 1800,
    seedingPolicy: {
      ratioGoal: 2,
      seedTimeGoalMinutes: 240,
      seedTimeCounting: "CUMULATIVE",
      ...policy,
    },
    ...over,
  });
  assert.deepEqual(seedingGoalProgress(torrent({}, {})), {
    ratio: 25,
    seedTime: 50,
  });
  // Consecutive counting reads the current run, not every second seeded.
  assert.equal(
    seedingGoalProgress(torrent({}, { seedTimeCounting: "CONSECUTIVE" }))
      .seedTime,
    12.5,
  );
  // No goal is no bar; a goal of zero is met at once; past the goal stays full.
  assert.deepEqual(
    seedingGoalProgress(
      torrent({}, { ratioGoal: null, seedTimeGoalMinutes: null }),
    ),
    { ratio: null, seedTime: null },
  );
  assert.equal(seedingGoalProgress(torrent({}, { ratioGoal: 0 })).ratio, 100);
  assert.equal(seedingGoalProgress(torrent({ ratio: 3 }, {})).ratio, 100);
});

test("a tracker's I2P cause is worded from the dictionary, else its message shows", () => {
  const keys = Object.values(trackerI2pCauseKey);
  assert.equal(keys.length, 26);
  assert.equal(new Set(keys).size, keys.length);
  assert.equal(new Set(keys.map((key) => nextEn[key])).size, keys.length);
  for (const [cause, key] of Object.entries(trackerI2pCauseKey)) {
    assert.ok(nextEn[key], key);
    assert.equal(
      trackerMessage(t, {
        i2pCause: cause as TrackerI2pCause,
        message: "the router's words",
      }),
      nextEn[key],
      cause,
    );
  }
  assert.equal(
    trackerMessage(t, { i2pCause: null, message: "tracker words" }),
    "tracker words",
  );
  assert.equal(trackerMessage(t, { i2pCause: null, message: null }), null);
  // A cause a newer server sends that the interface does not word keeps the
  // message.
  assert.equal(
    trackerMessage(t, {
      i2pCause: "SOMETHING_NEW" as TrackerI2pCause,
      message: "router words",
    }),
    "router words",
  );
});
