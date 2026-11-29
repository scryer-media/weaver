// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  rateLimitEdits,
  type RateLimits,
} from "../src/next/features/torrents/rate-limits.ts";

const limits = (
  uploadBps: number | null,
  downloadBps: number | null,
): RateLimits => ({ uploadBps, downloadBps });

const UNLIMITED = limits(null, null);

/** A server that answers each request when told to. */
function server() {
  const sent: RateLimits[] = [];
  let answer: ((limits: RateLimits | null) => void) | null = null;
  return {
    sent,
    send: (asked: RateLimits) => {
      assert.equal(answer, null, "two requests out at once");
      sent.push(asked);
      return new Promise<RateLimits | null>((resolve) => {
        answer = resolve;
      });
    },
    answer(with_: RateLimits | null) {
      assert.ok(answer, "no request is out");
      const resolve = answer;
      answer = null;
      resolve(with_);
    },
  };
}

/** Lets every answer already given be taken. */
const taken = () => new Promise<void>((resolve) => setImmediate(resolve));

test("an answer to an older edit keeps a later one", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(UNLIMITED);
  void edits.edit({ uploadBps: 100 }, send);
  void edits.edit({ downloadBps: 200 }, send);
  assert.deepEqual(sent, [limits(100, null)]);
  answer(limits(100, null));
  await taken();
  void edits.edit({ uploadBps: 150 }, send);
  answer(limits(100, 200));
  await taken();
  answer(limits(150, 200));
  await taken();
  assert.deepEqual(sent, [
    limits(100, null),
    limits(100, 200),
    limits(150, 200),
  ]);
});

test("edits that wait for an answer go as one", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(UNLIMITED);
  void edits.edit({ uploadBps: 1 }, send);
  void edits.edit({ uploadBps: 2 }, send);
  void edits.edit({ downloadBps: 3 }, send);
  void edits.edit({ uploadBps: 4 }, send);
  answer(limits(1, null));
  await taken();
  assert.deepEqual(sent, [limits(1, null), limits(4, 3)]);
});

test("a push while an edit is out or waits keeps it", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(UNLIMITED);
  void edits.edit({ uploadBps: 100 }, send);
  void edits.edit({ downloadBps: 200 }, send);
  edits.pushed(limits(null, 50));
  answer(limits(100, null));
  await taken();
  assert.deepEqual(sent.at(-1), limits(100, 200));
});

test("a push older than the last answer is not sent back", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(UNLIMITED);
  void edits.edit({ uploadBps: 100 }, send);
  answer(limits(100, null));
  await taken();
  void edits.edit({ uploadBps: 200 }, send);
  answer(limits(200, null));
  await taken();
  // The first edit's push comes after the second's answer.
  edits.pushed(limits(100, null));
  void edits.edit({ downloadBps: 5 }, send);
  assert.deepEqual(sent.at(-1), limits(200, 5));
});

test("another's change is taken once the answers are pushed", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(UNLIMITED);
  void edits.edit({ uploadBps: 100 }, send);
  // Its push comes before its answer.
  edits.pushed(limits(100, null));
  answer(limits(100, null));
  await taken();
  edits.pushed(limits(7, 8));
  void edits.edit({ downloadBps: 9 }, send);
  assert.deepEqual(sent.at(-1), limits(7, 9));
});

test("a refused edit is dropped and the one waiting still goes", async () => {
  const { sent, send, answer } = server();
  const edits = rateLimitEdits(limits(10, 20));
  void edits.edit({ uploadBps: 100 }, send);
  void edits.edit({ downloadBps: 200 }, send);
  answer(null);
  await taken();
  assert.deepEqual(sent, [limits(100, 20), limits(10, 200)]);
});

test("a request that fails outright does not stop the next", async () => {
  const { sent, send } = server();
  const edits = rateLimitEdits(UNLIMITED);
  await edits.edit({ uploadBps: 1 }, () => Promise.reject(new Error("lost")));
  void edits.edit({ downloadBps: 2 }, send);
  assert.deepEqual(sent, [limits(null, 2)]);
});
