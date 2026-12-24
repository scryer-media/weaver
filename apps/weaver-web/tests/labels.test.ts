// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { nextEn } from "../src/next/i18n/en.ts";
import { providerStateLabel } from "../src/next/i18n/labels.ts";

const words: Record<string, string> = nextEn;
const t = (key: string) => words[key] ?? key;

test("a news server's state is told by its label, and one this page has none for as unknown", () => {
  assert.equal(providerStateLabel(t, "healthy"), "healthy");
  assert.equal(providerStateLabel(t, "cooling_down"), "cooling down");
  assert.equal(providerStateLabel(t, "resting_now"), "Unknown: resting_now");
});
