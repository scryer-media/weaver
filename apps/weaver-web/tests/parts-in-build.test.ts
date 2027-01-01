// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { ConsumerKind } from "../src/lib/networking.ts";
import {
  consumerInBuild,
  i2pBrowsingListed,
  partPresence,
  partsInBuild,
  type PartsInBuild,
} from "../src/next/data/parts-in-build.ts";
import {
  SCHEDULE_ACTIONS,
  scheduleActionShown,
  type ScheduleActionKey,
} from "../src/next/data/schedule-options.ts";

const WHOLE: PartsInBuild = {
  crossSeedInBuild: true,
  searchInBuild: true,
  rssInBuild: true,
  i2pBrowsingInBuild: true,
};

test("an answer not here yet takes no part away, and one that is here is taken as it is", () => {
  assert.deepEqual(partsInBuild(undefined), WHOLE);
  for (const part of Object.keys(WHOLE)) {
    const parts = { ...WHOLE, [part]: false };
    const torrent = { ...parts, crossSeedEnabled: true };
    assert.deepEqual(partsInBuild({ settings: { torrent } }), parts);
  }
});

test("a part left out takes its own routes away and no others", () => {
  const kinds: ConsumerKind[] = [
    "OUTBOUND",
    "SERVER",
    "RSS",
    "CROSS_SEED_SEARCH",
    "I2P_BROWSING",
    "TORRENT_DEFAULT",
  ];
  const gone = (parts: Partial<PartsInBuild>) =>
    kinds.filter((kind) => !consumerInBuild(kind, { ...WHOLE, ...parts }));
  assert.deepEqual(gone({}), []);
  assert.deepEqual(gone({ rssInBuild: false }), ["RSS"]);
  assert.deepEqual(gone({ searchInBuild: false }), ["CROSS_SEED_SEARCH"]);
  assert.deepEqual(gone({ i2pBrowsingInBuild: false }), ["I2P_BROWSING"]);
  assert.deepEqual(gone({ crossSeedInBuild: false }), []);
});

test("a part with a switch is on only in a build that has it, and only once the server has said", () => {
  assert.equal(partPresence(true, true), "ON");
  assert.equal(partPresence(true, false), "OFF");
  assert.equal(partPresence(true, undefined), "UNKNOWN");
  for (const enabled of [true, false, undefined]) {
    assert.equal(partPresence(false, enabled), "OFF");
  }
});

test("the I2P Browsing page is listed only once browsing is known to be on", () => {
  assert.deepEqual((["ON", "OFF", "UNKNOWN"] as const).map(i2pBrowsingListed), [
    true,
    false,
    false,
  ]);
});

test("a schedule's actions show for what the server has", () => {
  const gone = (torrents: boolean, rssFeeds: boolean) =>
    SCHEDULE_ACTIONS.map(({ value }) => value).filter(
      (value) => !scheduleActionShown(value, { torrents, rssFeeds }),
    );
  assert.deepEqual(gone(true, true), []);
  assert.deepEqual(gone(true, false), ["PAUSE_RSS", "RESUME_RSS"]);
  assert.deepEqual(gone(false, true), [
    "PAUSE_CLASS:TORRENT",
    "RESUME_CLASS:TORRENT",
    "BANDWIDTH_SPLIT",
  ]);
  // One this build does not know is shown as it is.
  assert.equal(
    scheduleActionShown("NEWER" as ScheduleActionKey, {
      torrents: false,
      rssFeeds: false,
    }),
    true,
  );
});
