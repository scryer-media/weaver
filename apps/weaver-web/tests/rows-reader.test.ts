// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  createRowsReader,
  type RowsShown,
} from "../src/next/data/rows-reader.ts";
import { readAgain, type Answer, type Page } from "../src/next/data/rules.ts";

type Row = { id: string };
type RowsPage = Page<Row, number>;

const page = (ids: number[], next: number | null): RowsPage => ({
  rows: ids.map((id) => ({ id: String(id) })),
  next,
});

/** Lets every answer given so far land. */
const landed = () => new Promise((resolve) => setImmediate(resolve));

/** A reader whose requests are answered by the test. */
function rig() {
  const asked: {
    after: number | null;
    answer: (answer: Answer<RowsPage>) => void;
  }[] = [];
  const shown: RowsShown<Row, number>[] = [];
  const reader = createRowsReader<Row, number>((next) => shown.push(next));
  const read = (after: number | null) =>
    new Promise<Answer<RowsPage>>((answer) => asked.push({ after, answer }));
  return {
    asked,
    ids: () =>
      shown
        .at(-1)
        ?.held?.rows.map((row) => row.id)
        .join(" "),
    shown,
    refresh: () =>
      reader.refresh(read, (held, again) => readAgain(held.rows.length, again)),
    more: () => reader.more(read),
    stop: () => reader.stop(),
    answer: async (at: number, value: RowsPage) => {
      asked[at]!.answer({ ok: true, value });
      await landed();
    },
  };
}

test("a first read slower than the next refresh still lands", async () => {
  const list = rig();
  list.refresh();
  list.refresh();
  list.refresh();
  assert.equal(list.asked.length, 1);
  await list.answer(0, page([1, 2], 2));
  assert.equal(list.ids(), "1 2");
  assert.equal(list.shown.at(-1)?.loading, false);
});

test("a refresh waits for the one under way, and the next one reads", async () => {
  const list = rig();
  list.refresh();
  await list.answer(0, page([1, 2], 2));
  list.refresh();
  list.refresh();
  assert.equal(list.asked.length, 2);
  await list.answer(1, page([1, 3], 3));
  assert.equal(list.ids(), "1 3");
  list.refresh();
  assert.equal(list.asked.length, 3);
});

test("a read that failed does not hold off the next", async () => {
  const list = rig();
  list.refresh();
  list.asked[0]!.answer({ ok: false, failure: { kind: "GONE" } });
  await landed();
  assert.deepEqual(list.shown.at(-1)?.failure, { kind: "GONE" });
  list.refresh();
  await list.answer(1, page([1], null));
  assert.equal(list.ids(), "1");
  assert.equal(list.shown.at(-1)?.failure, null);
});

test("the next page takes the place of a refresh under way", async () => {
  const list = rig();
  list.refresh();
  await list.answer(0, page([1, 2], 2));
  list.refresh();
  list.more();
  assert.equal(list.shown.at(-1)?.loading, true);
  await list.answer(1, page([9], null));
  assert.equal(list.ids(), "1 2");
  // The page is still under way, so a refresh waits for it.
  list.refresh();
  assert.equal(list.asked.length, 3);
  assert.equal(list.asked[2]!.after, 2);
  await list.answer(2, page([3, 4], null));
  assert.equal(list.ids(), "1 2 3 4");
});

test("nothing lands after a stop, and a list shown again is read", async () => {
  const list = rig();
  list.refresh();
  list.stop();
  await list.answer(0, page([1], null));
  assert.equal(list.shown.length, 0);
  list.refresh();
  await list.answer(1, page([2], null));
  assert.equal(list.ids(), "2");
});
