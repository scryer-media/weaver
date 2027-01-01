// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  normalizeJobData,
  type DownloadWait,
  type GraphqlJobData,
} from "../src/lib/job-types.ts";
import {
  isActiveStatus,
  progressDisplayKind,
  statusI18nKey,
} from "../src/lib/status-tokens.ts";

function job(status: string, wait: DownloadWait | null) {
  return normalizeJobData({
    id: 1,
    status,
    downloadWait: wait,
    downloadRetryAtEpochMs: wait ? Date.now() + 300_000 : null,
    progressPercent: 0,
  } as GraphqlJobData);
}

test("a propagation hold is visible without looking like active downloading", () => {
  for (const status of ["QUEUED", "DOWNLOADING"]) {
    const held = job(status, "PROPAGATION_DELAY");
    assert.equal(held.status, "PROPAGATING");
    assert.equal(statusI18nKey(held.status), "status.propagating");
    assert.equal(isActiveStatus(held.status), false);
    assert.equal(progressDisplayKind(held.status, held.progress), "empty");
    assert.ok(held.downloadRetryAtEpochMs! > Date.now());
  }
});

test("the next API snapshot clears the propagation label when dispatch resumes", () => {
  assert.equal(job("DOWNLOADING", null).status, "DOWNLOADING");
  assert.equal(job("QUEUED", null).status, "QUEUED");
});

test("pause, terminal states, and unrelated retry reasons are not propagation holds", () => {
  assert.equal(job("PAUSED", "PROPAGATION_DELAY").status, "PAUSED");
  assert.equal(job("COMPLETED", "PROPAGATION_DELAY").status, "COMPLETE");
  assert.equal(job("DOWNLOADING", "TRANSPORT").status, "DOWNLOADING");
});

test("an NZB waiting for admission stays queued and exposes its reason", () => {
  const held = job("QUEUED", "NZB_SLOT");
  assert.equal(held.status, "QUEUED");
  assert.equal(isActiveStatus(held.status), false);
  assert.equal(held.downloadWait, "NZB_SLOT");
  assert.equal(progressDisplayKind(held.status, held.progress), "empty");
});
