// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  bandwidthInput,
  checkLimit,
  limitField,
  MAX_LIMIT_BPS,
} from "../src/limit.ts";
import { setDownloadLimit } from "../src/operations.ts";
import { WeaverClient } from "../src/weaver.ts";
import { LINK, memory } from "./memory.ts";

test("a limit typed in MB/s", () => {
  for (const [typed, bytesPerSecond] of [
    ["10", 10_000_000],
    [" 1.5 ", 1_500_000],
    ["1,5", 1_500_000],
    [".5", 500_000],
    ["2.", 2_000_000],
    ["0", 0],
    ["2147.483647", MAX_LIMIT_BPS],
  ] as const) {
    const limit = { kind: "limit", bytesPerSecond };
    assert.deepEqual(checkLimit(typed), limit, typed);
  }
  for (const [typed, fault] of [
    ["", "required"],
    ["  ", "required"],
    ["-1", "invalid"],
    ["1e3", "invalid"],
    ["Infinity", "invalid"],
    ["NaN", "invalid"],
    ["0x10", "invalid"],
    ["1.2.3", "invalid"],
    [".", "invalid"],
    ["0.0000001", "invalid"],
    ["2147.483648", "tooLarge"],
    ["9".repeat(400), "tooLarge"],
  ] as const) {
    assert.deepEqual(checkLimit(typed), { kind: "fault", fault }, typed);
  }
  assert.equal(limitField(1_500_000), "1.5");
  assert.equal(limitField(null), "");
});

test("a limit is sent without the upload limit, which Weaver keeps", async () => {
  assert.deepEqual(bandwidthInput({ kind: "limit", bytesPerSecond: 5 }), {
    downloadBps: 5,
  });
  assert.deepEqual(bandwidthInput({ kind: "none" }), { downloadBps: null });
  const { local } = memory();
  await local.set({ link: LINK });
  const asked: unknown[] = [];
  const weaver = new WeaverClient({
    now: () => 0,
    local,
    fetch: async (_, init) => {
      asked.push(JSON.parse(String(init.body)).variables);
      return new Response(JSON.stringify({ data: { setBandwidth: {} } }));
    },
  });
  assert.equal((await setDownloadLimit(weaver, { kind: "none" })).kind, "ok");
  assert.deepEqual(asked, [{ input: { downloadBps: null } }]);
});
