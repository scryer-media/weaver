// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { TOUCH_MEDIA } from "../src/next/components/use-touch-layout.ts";

test("the touch variant and the touch hook ask the same media query", () => {
  const css = readFileSync(
    new URL("../src/next/theme.css", import.meta.url),
    "utf8",
  );
  const variant = /@custom-variant wv-touch \(@media (.+)\);/.exec(css);
  assert.ok(variant, "theme.css defines the wv-touch variant");
  assert.equal(variant[1], TOUCH_MEDIA);
});
