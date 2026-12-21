// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  CONFIRM_ONCE,
  confirmOnceDismissed,
  heldDismissedConfirmations,
  holdDismissedConfirmations,
  noteDismissedConfirmations,
  withDismissed,
  withoutDismissed,
} from "../src/next/data/confirm-once.ts";

const id = CONFIRM_ONCE.superSeeding;

test("a confirmation asks until the server keeps it dismissed", () => {
  assert.equal(confirmOnceDismissed(null, id), false, "not loaded yet");
  assert.equal(confirmOnceDismissed([], id), false);
  assert.equal(confirmOnceDismissed(["other.id"], id), false);
  assert.equal(confirmOnceDismissed(["other.id", id], id), true);
});

test("a dismiss adds its id once, and a failed save takes it back", () => {
  assert.deepEqual(withDismissed(null, id), [id]);
  assert.deepEqual(withDismissed(["other.id"], id), ["other.id", id]);
  assert.deepEqual(withDismissed([id], id), [id]);
  assert.deepEqual(withoutDismissed(["other.id", id], id), ["other.id"]);
  assert.equal(withoutDismissed(null, id), null);
});

test("the held ids are unknown until the server answers", () => {
  holdDismissedConfirmations(null);
  noteDismissedConfirmations(undefined);
  assert.equal(heldDismissedConfirmations(), null, "no answer keeps unknown");
  noteDismissedConfirmations([id]);
  assert.deepEqual(heldDismissedConfirmations(), [id]);
  noteDismissedConfirmations(null);
  assert.deepEqual(
    heldDismissedConfirmations(),
    [id],
    "a later failure keeps them",
  );
  noteDismissedConfirmations([]);
  assert.deepEqual(heldDismissedConfirmations(), []);
  holdDismissedConfirmations(null);
});
