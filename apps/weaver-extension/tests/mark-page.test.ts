// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";

test("the page is marked only on the background's word", async () => {
  const set: [string, string][] = [];
  const asked: unknown[] = [];
  let answer: () => Promise<unknown> = async () => null;
  Object.assign(globalThis, {
    chrome: {
      runtime: {
        sendMessage: (message: unknown) => (asked.push(message), answer()),
      },
    },
    document: {
      documentElement: {
        setAttribute: (name: string, value: string) =>
          void set.push([name, value]),
      },
    },
  });
  const before = Object.keys(globalThis);
  let runs = 0;
  const run = async (answers: () => Promise<unknown>) => {
    answer = answers;
    await import(`../src/mark-page.ts?${(runs += 1)}`);
    await new Promise((next) => setImmediate(next));
  };

  await run(async () => ({ kind: "notLinked" }));
  await run(async () => null);
  await run(() => Promise.reject(new Error("nobody is there")));
  assert.deepEqual(set, []);

  await run(async () => ({ kind: "linked", version: "1.2.3" }));
  assert.deepEqual(set, [["data-weaver-extension", "1.2.3"]]);
  assert.equal(asked.length, runs);
  for (const message of asked) {
    assert.deepEqual(message, { name: "mark", ask: null });
  }
  assert.deepEqual(Object.keys(globalThis), before);
});
