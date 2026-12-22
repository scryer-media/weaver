// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  crossSeedRefusalText,
  crossSeedStateKey,
  type CrossSeedRefusal,
} from "../src/lib/cross-seeds.ts";
import { nextEn } from "../src/next/i18n/en.ts";

const t = (key: string) => (nextEn as Record<string, string>)[key] ?? key;

const refusal = (over: Partial<CrossSeedRefusal>): CrossSeedRefusal => ({
  code: "NOT_PROVEN",
  reason: "SOURCE_UNCHECKED",
  torrentId: null,
  ...over,
});

test("a refusal reads as its code, its reason and the torrent it names", () => {
  assert.equal(
    crossSeedRefusalText(t, refusal({ torrentId: 7 })),
    "Files not proven alike · Source needs a recheck · #7",
  );
});

test("a reason that says no more than its code is left out", () => {
  assert.equal(
    crossSeedRefusalText(
      t,
      refusal({ code: "ALREADY_HELD", reason: "ALREADY_HELD", torrentId: 7 }),
    ),
    "Already here · #7",
  );
  assert.equal(
    crossSeedRefusalText(
      t,
      refusal({ code: "NOTHING_ALIKE", reason: "NO_FILE_ALIKE" }),
    ),
    "No torrent with such a file",
  );
});

test("a listed cross-seed's state is named as the queue names it", () => {
  assert.equal(crossSeedStateKey("SEEDING"), "status.seeding");
  assert.equal(crossSeedStateKey("STOPPED"), "next.quota.stopped");
  assert.equal(crossSeedStateKey("FILES_MISSING"), "next.torrent.filesMissing");
});
