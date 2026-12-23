// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  actionValueLabel,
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
