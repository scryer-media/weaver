// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  actionValueLabel,
  movedOrder,
  type ActionKind,
} from "../src/next/features/rules/rules-model.ts";

test("a limit reads as a rate, and none as a phrase", () => {
  for (const kind of ["SET_UPLOAD_LIMIT", "SET_DOWNLOAD_LIMIT"] as const) {
    assert.deepEqual(actionValueLabel({ kind, value: "1572864" }), {
      text: "1.5 MB/s",
    });
    assert.deepEqual(actionValueLabel({ kind, value: "0" }), {
      key: "next.rules.action.noLimit",
    });
    assert.equal(actionValueLabel({ kind, value: null }), null);
  }
});

test("a tag is shown as it is", () => {
  for (const kind of ["ADD_TAG", "REMOVE_TAG"] as const) {
    assert.deepEqual(actionValueLabel({ kind, value: "0" }), { text: "0" });
    assert.equal(actionValueLabel({ kind, value: null }), null);
  }
});

test("a script run gives the id of its script job", () => {
  const kind = "RUN_SCRIPT";
  assert.deepEqual(actionValueLabel({ kind, value: "12" }), {
    scriptJob: "12",
  });
  assert.equal(actionValueLabel({ kind, value: null }), null);
});

test("an action that takes no value shows none", () => {
  const kinds: ActionKind[] = ["PAUSE", "RESUME", "STOP_SEEDING"];
  for (const kind of kinds) {
    assert.equal(actionValueLabel({ kind, value: "5" }), null);
  }
});

test("a rule moves up and down past the others", () => {
  const rules = Object.freeze([1, 2, 3, 4]);
  assert.deepEqual(movedOrder(rules, 1, 1), [2, 1, 3, 4]);
  assert.deepEqual(movedOrder(rules, 1, 3), [2, 3, 4, 1]);
  assert.deepEqual(movedOrder(rules, 4, 0), [4, 1, 2, 3]);
  assert.deepEqual(movedOrder(rules, 3, 1), [1, 3, 2, 4]);
});

test("the order is the same array when nothing moves", () => {
  const rules = [1, 2, 3];
  assert.equal(movedOrder(rules, 2, 1), rules);
  assert.equal(movedOrder(rules, 9, 1), rules);
  assert.equal(movedOrder(rules, 1, -1), rules);
  assert.equal(movedOrder(rules, 1, 3), rules);
});
