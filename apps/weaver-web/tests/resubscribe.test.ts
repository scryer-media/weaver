// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import { GraphQLError } from "graphql";
import {
  afterComplete,
  followSubscription,
} from "../src/graphql/resubscribe.ts";

type Followed = Parameters<typeof followSubscription>[0];
type ServerSide = Parameters<Followed["open"]>[0];

const coded = (code: string) => ({
  data: null,
  errors: [new GraphQLError("refused", { extensions: { code } })],
});
const expired = coded("CURSOR_EXPIRED");

/** A followed subscription whose server and clock the test plays. */
function follow() {
  const opened: ServerSide[] = [];
  const heard: unknown[] = [];
  const waits: number[] = [];
  let due: (() => void) | null = null;
  let waiting = 0;
  let reopened = 0;
  let current = true;
  const stop = followSubscription({
    open: (sink) => {
      opened.push(sink);
      // The socket library completes a sink once it is unsubscribed.
      return () => sink.complete();
    },
    sink: {
      next: (payload) => heard.push(payload),
      error: () => heard.push("error"),
      complete: () => heard.push("complete"),
    },
    current: () => current,
    waiting: (on) => (waiting += on ? 1 : -1),
    reopened: () => (reopened += 1),
    timers: {
      setTimeout: (run, delayMs) => {
        waits.push(delayMs);
        due = run;
        return run;
      },
      clearTimeout: () => (due = null),
    },
  });
  return {
    opened,
    heard,
    waits,
    stop,
    server: () => opened.at(-1)!,
    waitOver: () => {
      const run = due;
      due = null;
      run?.();
    },
    replaceSocket: () => (current = false),
    state: () => ({ opens: opened.length, waiting, reopened }),
  };
}

test("a completed subscription is opened again while the page wants it", () => {
  const live = { data: { queueEvents: { kind: "ITEM_REMOVED" } } };
  const again = { kind: "resubscribe", waitMs: 1_000 };
  const over = { kind: "over" };
  for (const [wanted, last, expected] of [
    [true, null, again],
    [true, live, again],
    [true, expired, again],
    [false, live, over],
    [false, expired, over],
    // The torrent it followed is gone.
    [true, { data: { torrentUpdates: null } }, over],
  ] as const) {
    assert.deepEqual(afterComplete({ wanted, last, endings: 0 }), expected);
  }
});

test("the wait doubles up to half a minute", () => {
  const waits = [0, 1, 2, 3, 4, 5, 60].map((endings) => {
    const next = afterComplete({ wanted: true, last: null, endings });
    return next.kind === "resubscribe" ? next.waitMs : null;
  });
  assert.deepEqual(waits, [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]);
});

test("an end with CURSOR_EXPIRED is told, polled through and subscribed again", () => {
  const page = follow();
  page.server().next(expired);
  page.server().complete();
  assert.deepEqual(page.heard, [expired]);
  assert.deepEqual(page.state(), { opens: 1, waiting: 1, reopened: 0 });

  page.waitOver();
  assert.deepEqual(page.state(), { opens: 2, waiting: 0, reopened: 1 });

  // The first data after the error clears it.
  const live = { data: { queueEvents: { kind: "ITEM_REMOVED" } } };
  page.server().next(live);
  page.server().next(live);
  assert.deepEqual(page.heard, [expired, { ...live, errors: [] }, live]);
});

test("ends without data wait longer, and data starts the waits over", () => {
  const page = follow();
  for (let end = 0; end < 3; end += 1) {
    page.server().next(expired);
    page.server().complete();
    page.waitOver();
  }
  page.server().next({ data: { tick: 1 } });
  page.server().complete();
  assert.deepEqual(page.waits, [1_000, 2_000, 4_000, 1_000]);
});

test("a page that stops following does not subscribe again", () => {
  const live = follow();
  live.stop();
  assert.deepEqual(live.waits, []);

  const waiting = follow();
  waiting.server().complete();
  waiting.stop();
  waiting.waitOver();
  assert.deepEqual(waiting.state(), { opens: 1, waiting: 0, reopened: 0 });
});

test("a socket's close is the socket library's, and an error is the last", () => {
  // The library opens the subscription again itself; it tells the sink
  // nothing until it gives up, and then an error.
  const page = follow();
  page.server().error(new CloseEvent("close", { code: 1006 }));
  assert.deepEqual(page.heard, ["error"]);
  assert.deepEqual(page.waits, []);

  // A transport the page replaced completes what it held.
  const replaced = follow();
  replaced.replaceSocket();
  replaced.server().complete();
  assert.deepEqual(replaced.heard, ["complete"]);
  assert.deepEqual(replaced.waits, []);
});
