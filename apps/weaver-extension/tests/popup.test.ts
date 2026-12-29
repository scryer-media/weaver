// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { AnsweredRequests, MAX_ANSWERED } from "../src/answered.ts";
import { rateText, spanText, timeText } from "../src/format.ts";
import { popupView, type PopupHeld } from "../src/popup-view.ts";
import { toTextKey } from "../src/text-keys.ts";

const NOTHING: PopupHeld = {
  base: null,
  linkEnded: false,
  browsing: null,
  turning: null,
  catchClicks: null,
  sends: [],
  queue: null,
  fault: null,
  panel: "none",
  acting: false,
  links: null,
};
const LINKED: PopupHeld = { ...NOTHING, base: "http://weaver.test:9090/base" };
const glance = {
  active: 1,
  queued: 2,
  bytesPerSecond: 3,
  limitBps: null,
  paused: false,
  resumeAt: null,
};
const queue = { kind: "ok", data: glance } as const;

test("without a link there is no queue, and no view of links", () => {
  const view = popupView({ ...NOTHING, links: { kind: "loading" }, queue });
  assert.deepEqual(view.weaver, { kind: "notLinked", ended: false });
  assert.equal(view.links, null);
  assert.deepEqual(view.catching, { kind: "off", why: "notLinked" });
  const ended = popupView({ ...NOTHING, linkEnded: true });
  assert.deepEqual(ended.weaver, { kind: "notLinked", ended: true });
});

test("the queue is loading, failed or ready", () => {
  const seen = (held: Partial<PopupHeld>) => {
    const { weaver } = popupView({ ...LINKED, ...held });
    assert.ok(weaver.kind === "linked");
    assert.equal(weaver.host, "weaver.test:9090");
    return weaver.queue;
  };
  assert.deepEqual(seen({}), { kind: "loading" });
  const why = { kind: "noAnswer", cause: "timedOut" } as const;
  assert.deepEqual(seen({ queue: why, panel: "limit" }), {
    kind: "failed",
    why,
  });
  const ready = { kind: "ready", glance, fault: null, acting: false };
  assert.deepEqual(seen({ queue, panel: "pause" }), {
    ...ready,
    panel: "pause",
  });
  const data = { ...glance, paused: true };
  assert.deepEqual(seen({ queue: { kind: "ok", data }, panel: "pause" }), {
    ...ready,
    glance: data,
    panel: "none",
  });
});

test("the switch shows what is asked for until it is so", () => {
  const on = (held: Partial<PopupHeld>) =>
    popupView({ ...NOTHING, ...held }).browsing.on;
  assert.equal(on({}), false);
  assert.equal(on({ browsing: { kind: "off" } }), false);
  assert.equal(on({ browsing: { kind: "notConfigured" } }), false);
  assert.equal(on({ browsing: { kind: "notListening" } }), true);
  assert.equal(on({ browsing: { kind: "off" }, turning: true }), true);
  assert.equal(on({ browsing: { kind: "on" }, turning: false }), false);
});

test("a string's name is checked", () => {
  assert.equal(toTextKey("send"), "send");
  for (const name of [undefined, "", "toString", "noSuchText"]) {
    assert.equal(toTextKey(name), null, name);
  }
});

test("the requests answered are bounded, the oldest dropped", () => {
  const answered = new AnsweredRequests();
  for (let at = 0; at <= MAX_ANSWERED; at += 1) answered.add(String(at));
  assert.equal(answered.size, MAX_ANSWERED);
  assert.equal(answered.has("0"), false);
  assert.equal(answered.has("1"), true);
  answered.forget("1");
  assert.equal(answered.has("1"), false);
  assert.equal(answered.size, MAX_ANSWERED - 1);
});

test("numbers as they are read", () => {
  assert.equal(rateText(999), "999 B/s");
  assert.equal(rateText(1_500_000), "1.5 MB/s");
  assert.equal(spanText(900, "en"), "15 minutes");
  assert.equal(spanText(3600, "en"), "1 hour");
  const noon = new Date(2026, 0, 2, 12, 0).getTime();
  const today = timeText(noon, noon, "en");
  assert.match(today, /12:00/);
  assert.notEqual(timeText(noon, noon + 86_400_000, "en"), today);
});
