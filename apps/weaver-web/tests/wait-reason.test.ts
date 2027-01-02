// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { DownloadWait } from "../src/lib/job-types.ts";
import {
  downloadWaitDetail,
  stageWaitDetail,
} from "../src/next/data/wait-reason.ts";
import { englishTranslate as t } from "./english-translate.ts";

test("a download waiting on servers refusing the login names them", () => {
  for (const [downloadWaitServers, named] of [
    [["news.example.com:563"], "news.example.com:563"],
    [
      ["a.example.com:563", "b.example.com:119"],
      "a.example.com:563, b.example.com:119",
    ],
    [["[2001:db8::1]:563"], "[2001:db8::1]:563"],
  ] as const) {
    assert.equal(
      downloadWaitDetail(t, {
        downloadWait: "LOGIN_REFUSED",
        downloadWaitServers: [...downloadWaitServers],
      }),
      `Waiting: login refused by ${named}`,
    );
  }
});

test("the other download waits read as before", () => {
  const said = (downloadWait: DownloadWait, downloadWaitReason?: string) =>
    downloadWaitDetail(t, { downloadWait, downloadWaitReason });
  assert.equal(said("DISK_SPACE"), "Low disk space");
  assert.equal(said("NZB_SLOT"), "Waiting for an NZB slot");
  // A wait the daemon words itself is shown as it came.
  assert.equal(
    said("LOGIN_BLOCKED", "NNTP authentication blocked"),
    "NNTP authentication blocked",
  );
  assert.equal(
    downloadWaitDetail(t, {
      downloadWait: "TORRENT_DETAIL",
      downloadWaitDetail: "Not seeding: route down",
    }),
    "Not seeding: route down",
  );
  assert.equal(
    said("FOLDER_CHANGED"),
    "Stopped: folder changed, recheck needed",
  );
  // One this page has no words for is told as unknown.
  assert.equal(said("COPY_FAILED"), "Unknown: copy_failed");
  assert.equal(said("FUTURE_WAIT" as DownloadWait), "Unknown: future_wait");
  assert.equal(downloadWaitDetail(t, { downloadWait: null }), null);
});

test("a wait for a share says what the share lacks", () => {
  assert.equal(
    stageWaitDetail(t, "SHARE_UNREACHABLE"),
    "Waiting for the share",
  );
  assert.equal(stageWaitDetail(t, "SHARE_FULL"), "Share is full");
  assert.equal(stageWaitDetail(t, "SHARE_BUSY"), "Share is busy");
});
