// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";

import { englishTranslate } from "./english-translate.ts";
import {
  TRACKER_FILE_SETTINGS,
  trackerFileValueText,
  type TrackerFileValue,
} from "../src/next/data/tracker-file.ts";

const NONE: TrackerFileValue = {
  state: "INHERIT",
  enabled: null,
  encryption: null,
  transport: null,
  ratio: null,
  minutes: null,
  goalMode: null,
  action: null,
  counting: null,
};

test("a tracker file's value is worded by its own kind", () => {
  const text = (value: Partial<TrackerFileValue>) =>
    trackerFileValueText(
      englishTranslate,
      { ...NONE, state: "SET", ...value },
      (minutes) => `${minutes} minutes`,
    );
  assert.equal(text({ state: "INHERIT" }), "—");
  assert.equal(text({ state: "OFF" }), "Off");
  assert.equal(text({ enabled: true }), "On");
  assert.equal(text({ enabled: false }), "Off");
  assert.equal(text({ transport: "UTP" }), "uTP");
  assert.equal(text({ transport: "TCP" }), "TCP");
  assert.equal(text({ ratio: 1.5 }), "1.5");
  assert.equal(text({ minutes: 0 }), "0 minutes");
  assert.equal(
    text({ encryption: "REQUIRE" }),
    englishTranslate("next.torrents.encryptionAlways"),
  );
  assert.equal(
    text({ goalMode: "ALL" }),
    englishTranslate("next.seeding.modeAll"),
  );
  assert.equal(
    text({ action: "SUPER_SEED" }),
    englishTranslate("next.seeding.actionSuperSeed"),
  );
  assert.equal(text({ counting: "CONSECUTIVE" }), "Current run");
});

test("every setting a tracker file gives has a label", () => {
  for (const key of Object.values(TRACKER_FILE_SETTINGS))
    assert.notEqual(englishTranslate(key), key);
});
