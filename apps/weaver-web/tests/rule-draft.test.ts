// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { NOTHING_REFUSED } from "../src/next/data/rules.ts";
import { creationOf } from "../src/next/features/rules/rule-draft.ts";
import type { RuleStanding } from "../src/next/features/rules/rules-model.ts";

test("a rule that was made is kept, edited meanwhile or not", () => {
  const rule = { id: 7, name: "One", revision: 1 } as RuleStanding;
  assert.deepEqual(creationOf({ rule }, false), { kind: "OPENED", rule });
  assert.deepEqual(creationOf({ rule }, true), { kind: "EDITED_ON", rule });
});

test("what was found in a new rule shows only for the text that was sent", () => {
  const refusal = NOTHING_REFUSED;
  assert.deepEqual(creationOf({ refusal }, false), {
    kind: "REFUSED",
    refusal,
  });
  assert.deepEqual(creationOf({ refusal }, true), { kind: "OUTDATED" });
});
