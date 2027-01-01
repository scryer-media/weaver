// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ExecutionResult, Sink } from "graphql-ws";
import type { Timers } from "../next/data/timers.ts";

const FIRST_WAIT_MS = 1_000;
const LONGEST_WAIT_MS = 30_000;

type Payload = ExecutionResult;
type PayloadSink = Sink<Payload>;

/** What one subscription has come to when the server completes it. */
interface CompletedSubscription {
  /** Whether the page still follows it, over the socket it was opened on. */
  wanted: boolean;
  /** The last message the server sent for it, if any. */
  last: Payload | null;
  /** How many times it ended since it last brought data. */
  endings: number;
}

export type AfterComplete =
  { kind: "over" } | { kind: "resubscribe"; waitMs: number };

/**
 * What to do when the server completes a subscription. One the page still
 * wants is opened again after a wait, which doubles while it keeps ending
 * without data. One whose last word was null is over: what it followed is
 * gone.
 */
export function afterComplete({
  wanted,
  last,
  endings,
}: CompletedSubscription): AfterComplete {
  if (!wanted || saysGone(last)) return { kind: "over" };
  return {
    kind: "resubscribe",
    waitMs: Math.min(FIRST_WAIT_MS * 2 ** endings, LONGEST_WAIT_MS),
  };
}

const failed = (payload: Payload) => (payload.errors?.length ?? 0) > 0;

function saysGone(last: Payload | null): boolean {
  if (last === null || failed(last) || !last.data) return false;
  return Object.values(last.data).every((value) => value === null);
}

interface Resubscribing {
  /** Opens the subscription once; returns what stops it. */
  open: (sink: PayloadSink) => () => void;
  sink: PayloadSink;
  /** Whether the socket it opens on is still the page's. */
  current: () => boolean;
  /** Told when a wait to open again starts, and when it is over. */
  waiting: (waiting: boolean) => void;
  /** Told each time it was opened again. */
  reopened: () => void;
  timers: Timers;
}

/**
 * Follows a subscription across the ends the server gives it, until the page
 * stops it. A socket that closes is not an end: the socket library opens the
 * subscription again on the next socket, and reports an error once it gives
 * up. An error, a refusal included, is passed on and is the last of it.
 */
export function followSubscription({
  open,
  sink,
  current,
  waiting,
  reopened,
  timers,
}: Resubscribing): () => void {
  let stopped = false;
  let endings = 0;
  let failing = false;
  let timer: unknown = null;
  let stop = () => {};

  const start = () => {
    let last: Payload | null = null;
    stop = open({
      next(payload) {
        last = payload;
        if (failed(payload)) {
          failing = true;
          sink.next(payload);
          return;
        }
        endings = 0;
        // The page's client keeps an operation's errors until told of none.
        sink.next(failing ? { ...payload, errors: [] } : payload);
        failing = false;
      },
      error(error) {
        sink.error(error);
      },
      complete() {
        const wanted = !stopped && current();
        const next = afterComplete({ wanted, last, endings });
        switch (next.kind) {
          case "over":
            sink.complete();
            return;
          case "resubscribe":
            endings += 1;
            waiting(true);
            timer = timers.setTimeout(() => {
              timer = null;
              waiting(false);
              if (!current()) {
                sink.complete();
                return;
              }
              start();
              reopened();
            }, next.waitMs);
        }
      },
    });
  };
  start();

  return () => {
    stopped = true;
    if (timer !== null) {
      timers.clearTimeout(timer);
      timer = null;
      waiting(false);
    }
    stop();
  };
}
