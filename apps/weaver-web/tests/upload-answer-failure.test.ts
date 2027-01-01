// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import { answerFailure } from "../src/next/features/upload/answer-failure.ts";
import { englishTranslate } from "./english-translate.ts";

const SAID = "said by the daemon";
const failure = (extensions?: Record<string, unknown>) =>
  answerFailure(englishTranslate, { errors: [{ message: SAID, extensions }] });

test("each I2P address reason is shown in the reader's words", () => {
  for (const reason of [
    "I2P_HOST_OFF_I2P",
    "OTHER_HOST_ON_I2P",
    "HTTPS_ON_I2P",
  ])
    assert.equal(
      failure({ code: "INVALID_INPUT", reason }),
      englishTranslate(`next.crossSeed.status.${reason}`),
    );
});

test("any other refusal keeps the daemon's sentence", () => {
  assert.equal(failure(), SAID);
  assert.equal(failure({ code: "INVALID_INPUT" }), SAID);
  assert.equal(failure({ code: "INVALID_INPUT", reason: "NEWER" }), SAID);
  // The reason is one of its code's: under another code it says nothing.
  assert.equal(failure({ code: "CONFLICT", reason: "HTTPS_ON_I2P" }), SAID);
});

test("an answer without errors is no failure", () => {
  assert.equal(answerFailure(englishTranslate, undefined), null);
  assert.equal(answerFailure(englishTranslate, {}), null);
  assert.equal(answerFailure(englishTranslate, { errors: [] }), null);
});
