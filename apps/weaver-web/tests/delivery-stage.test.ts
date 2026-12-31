// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import en from "../src/lib/i18n/locales/en.ts";
import { normalizeJobData, type GraphqlJobData } from "../src/lib/job-types.ts";
import { statusI18nKey } from "../src/lib/status-tokens.ts";

function label(status: string, deliveryStage?: "MOVING" | "SENDING" | null) {
  const job = normalizeJobData({
    id: 1,
    status,
    deliveryStage,
    progressPercent: 100,
  } as GraphqlJobData);
  return en[statusI18nKey(job.status) as keyof typeof en];
}

test("a job sent to a share says so, and one that is moved does not", () => {
  assert.equal(label("FINALIZING", "SENDING"), "Sending to share");
  assert.notEqual(label("FINALIZING", "MOVING"), "Sending to share");
  assert.equal(label("FINALIZING", null), label("FINALIZING", "MOVING"));
  assert.equal(label("FINALIZING"), label("FINALIZING", "MOVING"));
});

test("a delivery stage changes no other state", () => {
  for (const status of ["DOWNLOADING", "COMPLETED", "FAILED"]) {
    assert.equal(label(status, "SENDING"), label(status, null));
  }
});
