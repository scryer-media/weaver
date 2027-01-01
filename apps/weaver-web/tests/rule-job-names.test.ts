// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { Answer } from "../src/next/data/rules.ts";
import {
  createJobNames,
  NAMES_KEPT,
} from "../src/next/features/rules/job-names.ts";

const ids = (from: number, count: number) =>
  Array.from({ length: count }, (_, at) => String(from + at));

function rig() {
  const asked: string[][] = [];
  let failing = false;
  let names: ReadonlyMap<string, string> = new Map();
  const want = createJobNames(
    async (wanted): Promise<Answer<ReadonlyMap<string, string>>> => {
      asked.push([...wanted]);
      return failing
        ? { ok: false, failure: { kind: "GONE" } }
        : { ok: true, value: new Map(wanted.map((id) => [id, `job ${id}`])) };
    },
    (next) => {
      names = next;
    },
  );
  return {
    asked,
    want,
    names: () => names,
    fail: (next: boolean) => {
      failing = next;
    },
  };
}

test("names are kept up to a bound, and one that went is asked for again", async () => {
  const jobs = rig();
  for (let page = 0; page < 60; page += 1) {
    await jobs.want(ids(page * 50, 50));
    assert.ok(jobs.names().size <= NAMES_KEPT);
  }
  assert.equal(jobs.names().get("0"), undefined);
  const before = jobs.asked.length;
  await jobs.want(["2999", "0"]);
  assert.deepEqual(jobs.asked.slice(before), [["0"]]);
  assert.equal(jobs.names().get("0"), "job 0");
});

test("the jobs in view keep their names, however many and however old", async () => {
  const jobs = rig();
  await jobs.want(["1"]);
  for (let page = 1; page < 40; page += 1) {
    await jobs.want(["1", ...ids(page * 50, 50)]);
  }
  assert.equal(jobs.names().get("1"), "job 1");
  const many = ids(10_000, NAMES_KEPT + 200);
  await jobs.want(many);
  assert.deepEqual([...jobs.names().keys()], many);
});

test("a request that failed is made again when the jobs are wanted", async () => {
  const jobs = rig();
  jobs.fail(true);
  await jobs.want(["1", "1", "2"]);
  jobs.fail(false);
  await jobs.want(["1", "2"]);
  await jobs.want(["1", "2"]);
  assert.deepEqual(jobs.asked, [
    ["1", "2"],
    ["1", "2"],
  ]);
  assert.equal(jobs.names().get("2"), "job 2");
});
