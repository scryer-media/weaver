// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { ConsumerKind } from "../src/lib/networking.ts";
import {
  consumerInBuild,
  i2pBrowsingListed,
  i2pBrowsingPresence,
  partsInBuild,
  type PartsInBuild,
} from "../src/next/data/parts-in-build.ts";
import {
  SCHEDULE_ACTIONS,
  scheduleActionShown,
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
    const torrent = { ...WHOLE, [part]: false };
    assert.deepEqual(partsInBuild({ settings: { torrent } }), torrent);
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

test("the I2P Browsing page is listed only once browsing is known to be on", () => {
  assert.equal(i2pBrowsingPresence(true, true), "ON");
  assert.equal(i2pBrowsingPresence(true, false), "OFF");
  assert.equal(i2pBrowsingPresence(true, undefined), "UNKNOWN");
  for (const enabled of [true, false, undefined]) {
    assert.equal(i2pBrowsingPresence(false, enabled), "OFF");
  }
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
  assert.deepEqual(gone(true, false), ["pause_rss", "resume_rss"]);
  assert.deepEqual(gone(false, true), [
    "pause_class:TORRENT",
    "resume_class:TORRENT",
    "bandwidth_split",
  ]);
  // One this build does not know is shown as it is.
  assert.equal(
    scheduleActionShown("newer", { torrents: false, rssFeeds: false }),
    true,
  );
});
