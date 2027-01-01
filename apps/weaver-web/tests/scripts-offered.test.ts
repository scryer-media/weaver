// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { scriptsOffered } from "../src/next/data/scripts-offered.ts";

test("script things show unless the server says it offers none", () => {
  assert.equal(scriptsOffered("OFFERED"), true);
  assert.equal(scriptsOffered("NOT_OFFERED_ON_PLATFORM"), false);
});

test("an answer not here yet takes nothing away", () => {
  assert.equal(scriptsOffered(undefined), true);
  assert.equal(scriptsOffered(null), true);
});
