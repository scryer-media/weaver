// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import {
  RAIL_MEDIA,
  ShellLayout,
  shellLayoutOf,
} from "../src/next/shell/shell-layout.ts";

test("the TV app has its own layout at any width, everything else a rail from 64rem", () => {
  assert.equal(shellLayoutOf("tv", false), ShellLayout.Tv);
  assert.equal(shellLayoutOf("tv", true), ShellLayout.Tv);
  for (const form of [null, "phone"] as const) {
    assert.equal(shellLayoutOf(form, false), ShellLayout.Drawer);
    assert.equal(shellLayoutOf(form, true), ShellLayout.Rail);
  }
});

test("the rail variant asks what the layout asks", () => {
  const css = readFileSync(
    new URL("../src/next/theme.css", import.meta.url),
    "utf8",
  );
  const variant =
    /@custom-variant wv-rail \{\s*@media ([^{]+?) \{\s*@slot;\s*\}\s*\}/.exec(
      css,
    );
  assert.ok(variant, "theme.css defines the wv-rail variant");
  assert.equal(variant[1], RAIL_MEDIA);
});
