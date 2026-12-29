// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  alarmWanted,
  itemPage,
  MAX_TRACKED,
  noticeId,
  noticeItem,
  recent,
  settle,
  toFate,
  track,
  TrackBook,
  TRACKED_MS,
  type Tracked,
} from "../src/tracking.ts";
import type { Answer } from "../src/weaver.ts";
import { LINK, memory } from "./memory.ts";

const of = (id: number, more: Partial<Tracked> = {}): Tracked => ({
  id,
  name: `item ${id}`,
  since: 0,
  missed: false,
  ...more,
});
const ok = (...states: [number, unknown][]): Answer<Map<number, unknown>> => ({
  kind: "ok",
  data: new Map(states),
});

test("an item's state, and one that is not known", () => {
  assert.equal(toFate("DOWNLOADING"), "running");
  assert.equal(toFate("PAUSED"), "running");
  assert.equal(toFate("SEEDING"), "done");
  assert.equal(toFate("COMPLETED"), "done");
  assert.equal(toFate("FAILED"), "failed");
  assert.equal(toFate(undefined), "gone");
  for (const state of ["NEW_STATE", "toString", null, 7]) {
    assert.equal(toFate(state), "running", String(state));
  }
});

test("the items tracked are bounded, by number and by age", () => {
  let held: Tracked[] = [];
  for (let id = 1; id <= MAX_TRACKED + 1; id += 1) held = track(held, of(id));
  assert.equal(held.length, MAX_TRACKED);
  assert.equal(held[0]?.id, MAX_TRACKED + 1);
  assert.equal(held.at(-1)?.id, 2);
  // Sent again: once, as the newest.
  assert.equal(track(held, of(2)).length, MAX_TRACKED);
  assert.deepEqual(recent([of(1), of(2, { since: 5 })], TRACKED_MS), [
    of(2, { since: 5 }),
  ]);
});

test("an answer ends some, and leaves the others", () => {
  const held = [of(1), of(2), of(3), of(4), of(5)];
  const states = new Map([
    [1, "QUEUED"],
    [2, "COMPLETED"],
    [3, "FAILED"],
  ]);
  const { kept, ended } = settle(held, [1, 2, 3, 4], states);
  assert.deepEqual(ended, [
    { id: 2, name: "item 2", how: "done" },
    { id: 3, name: "item 3", how: "failed" },
  ]);
  // The fifth was not asked about: it was sent while the answer came.
  assert.deepEqual(kept, [of(1), of(4, { missed: true }), of(5)]);
  // Missed twice in a row, it is gone, and nothing is said of it.
  assert.deepEqual(settle(kept, [1, 4], new Map([[1, "QUEUED"]])), {
    kept: [of(1), of(5)],
    ended: [],
  });
  assert.deepEqual(settle(kept, [4], new Map([[4, "QUEUED"]])).kept[1], of(4));
});

test("the alarm is there while something is tracked", () => {
  assert.equal(alarmWanted(null), false);
  assert.equal(alarmWanted([]), false);
  assert.equal(alarmWanted([of(1)]), true);
});

test("an end is told of once", async () => {
  const { local } = memory();
  await local.set({ link: LINK });
  const book = new TrackBook(local, () => 0);
  await book.add(1, "item 1");
  await book.add(2, "item 2");
  const asked: number[][] = [];
  const read = async (ids: number[]) => {
    asked.push(ids);
    return ok([1, "COMPLETED"], [2, "QUEUED"]);
  };
  const checks = await Promise.all([book.check(read), book.check(read)]);
  assert.deepEqual(checks.flat(), [{ id: 1, name: "item 1", how: "done" }]);
  assert.deepEqual(await local.get("tracked"), [of(2)]);
  assert.deepEqual(await book.check(read), []);
  assert.deepEqual(asked.at(-1), [2]);
});

test("no answer drops nothing, and an empty list asks nothing", async () => {
  const { local } = memory();
  await local.set({ link: LINK });
  const book = new TrackBook(local, () => 0);
  await book.add(1, "item 1");
  assert.deepEqual(await book.check(async () => ({ kind: "notLinked" })), []);
  assert.deepEqual(await local.get("tracked"), [of(1)]);
  await book.clear();
  assert.equal(await local.get("tracked"), null);
  await book.check(async () => assert.fail("asked"));
});

test("nothing is tracked while it is switched off, or not linked", async () => {
  const { local } = memory();
  const book = new TrackBook(local, () => 0);
  await book.add(1, "item 1");
  assert.equal(await local.get("tracked"), null);
  await local.set({ link: LINK, notifyEnds: false });
  await book.add(1, "item 1");
  assert.equal(await local.get("tracked"), null);
  await local.set({ notifyEnds: true });
  await book.add(1, "item 1");
  assert.deepEqual(await local.get("tracked"), [of(1)]);
});

test("a notification leads to its item", () => {
  assert.equal(noticeItem(noticeId(12)), 12);
  for (const notice of [
    "",
    "item:",
    "item:x",
    "12",
    `item:${"9".repeat(16)}`,
  ]) {
    assert.equal(noticeItem(notice), null, notice);
  }
  assert.equal(
    itemPage("http://w.test/base", 12),
    "http://w.test/base/jobs/12",
  );
});
