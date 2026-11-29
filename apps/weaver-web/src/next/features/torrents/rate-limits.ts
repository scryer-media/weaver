// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** A torrent's own limits, set both at once; null is unlimited. */
export interface RateLimits {
  uploadBps: number | null;
  downloadBps: number | null;
}

/** Sends both limits; resolves to the server's answer, or null when it refused them. */
export type SendRateLimits = (limits: RateLimits) => Promise<RateLimits | null>;

const same = (a: RateLimits, b: RateLimits) =>
  a.uploadBps === b.uploadBps && a.downloadBps === b.downloadBps;

/**
 * The edits made to one torrent's limits. Both limits go in every request,
 * so requests go one at a time, in the order the edits were made: an edit
 * made while one is out waits for its answer, joined with any others
 * waiting, and goes over what that answer says. So no answer and no push
 * undoes an edit made after it. A refused edit is dropped; those waiting go
 * over the limits as they stood.
 */
export function rateLimitEdits(initial: RateLimits) {
  // The limits as the server last gave them.
  let known = initial;
  let pushed = initial;
  // Answers no push has shown yet, oldest first: a push of one before the
  // last is older than what is known.
  let unseen: RateLimits[] = [];
  let waiting: Partial<RateLimits> | null = null;
  let sendWaiting: SendRateLimits | null = null;
  let out = false;

  const run = async () => {
    if (out) return;
    out = true;
    try {
      while (waiting && sendWaiting) {
        const change = waiting;
        waiting = null;
        const answer = await sendWaiting({ ...known, ...change }).catch(
          () => null,
        );
        if (!answer) continue;
        known = answer;
        unseen = same(answer, pushed) ? [] : [...unseen, answer];
      }
    } finally {
      out = false;
    }
  };

  return {
    /** Change some of the limits; `send` sends this edit and any still waiting. */
    edit(change: Partial<RateLimits>, send: SendRateLimits): Promise<void> {
      waiting = { ...waiting, ...change };
      sendWaiting = send;
      return run();
    },
    /** The limits as the torrent pushed them. */
    pushed(limits: RateLimits) {
      pushed = limits;
      const at = unseen.map((answer) => same(answer, limits)).lastIndexOf(true);
      // One the server did not answer here is another's change.
      unseen = at < 0 ? [] : unseen.slice(at + 1);
      if (unseen.length === 0) known = limits;
    },
  };
}
