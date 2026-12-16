// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  TOUCH_EXCLUDED,
  TOUCH_MEDIA,
  touchLayoutOf,
} from "../src/next/components/use-touch-layout.ts";

const css = readFileSync(
  new URL("../src/next/theme.css", import.meta.url),
  "utf8",
);
const variant =
  /@custom-variant wv-touch \{\s*@media ([^{]+?) \{\s*:where\(:root:not\(([^)]+)\)\) & \{\s*@slot;/.exec(
    css,
  );

test("the touch variant and the touch hook ask the same media query", () => {
  assert.ok(variant, "theme.css defines the wv-touch variant");
  assert.equal(variant[1], TOUCH_MEDIA);
});

test("the touch variant and the touch hook leave out the same page", () => {
  assert.ok(variant, "theme.css defines the wv-touch variant");
  assert.equal(variant[2], TOUCH_EXCLUDED);
});

test("the touch layout needs the query and is never the TV app's", () => {
  const root = (attributes: string) => ({
    matches: (selector: string) => selector === attributes,
  });
  assert.equal(touchLayoutOf(true, root("")), true);
  assert.equal(touchLayoutOf(false, root("")), false);
  assert.equal(touchLayoutOf(true, root(TOUCH_EXCLUDED)), false);
  assert.equal(
    touchLayoutOf(true, root('[data-weaver-android="phone"]')),
    true,
  );
});
