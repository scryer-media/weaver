// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import type { PageVisibility, Timers } from "../src/next/data/timers.ts";
import {
  EMPTY_LAYER,
  numberText,
  offersReset,
  postingChangesItself,
  refusedNumbers,
  resetNumber,
  type UploadJobStatus,
} from "../src/next/features/posting/data.ts";
import {
  createRefreshFanout,
  createUploadRefresh,
  presenceChanged,
} from "../src/next/features/posting/upload-refresh.ts";

function fakeTimers() {
  let now = 0;
  let nextId = 1;
  const pending = new Map<number, { at: number; run: () => void }>();
  const timers: Timers = {
    setTimeout(run, delayMs) {
      const id = nextId++;
      pending.set(id, { at: now + delayMs, run });
      return id;
    },
    clearTimeout(handle) {
      pending.delete(handle as number);
    },
  };
  const advance = (ms: number) => {
    now += ms;
    for (const [id, entry] of [...pending].sort((a, b) => a[1].at - b[1].at)) {
      if (entry.at <= now && pending.has(id)) {
        pending.delete(id);
        entry.run();
      }
    }
  };
  return { timers, advance, pendingCount: () => pending.size };
}

function fakeVisibility(initiallyVisible: boolean) {
  let visible = initiallyVisible;
  const listeners = new Set<() => void>();
  const visibility: PageVisibility = {
    visible: () => visible,
    subscribe(onChange) {
      listeners.add(onChange);
      return () => listeners.delete(onChange);
    },
  };
  const show = (next: boolean) => {
    visible = next;
    for (const listener of [...listeners]) listener();
  };
  return { visibility, show, listenerCount: () => listeners.size };
}

const PERIOD = 10_000;

interface Shown {
  jobs: boolean;
  running: boolean;
  torrentJobs?: boolean;
  torrentRunning?: boolean;
  revision?: number;
}

/** The presence the shell holds: no torrent job, and the first revision, unless the test says so. */
const whole = (shown: Shown) => ({
  available: true,
  torrentJobs: false,
  torrentRunning: false,
  revision: 0,
  ...shown,
});

/** A list refresh as the Upload list makes one: polling follows a run of either kind. */
function listRefresh(
  page: ReturnType<typeof fakeVisibility>,
  clock: ReturnType<typeof fakeTimers>,
  read: () => void,
  initial: Shown,
) {
  const refresh = createUploadRefresh(
    read,
    PERIOD,
    page.visibility,
    clock.timers,
  );
  const polls = (shown: Shown) =>
    shown.running || shown.torrentRunning === true;
  refresh.update(whole(initial), polls(initial));
  return {
    presence: (next: Shown) => refresh.update(whole(next), polls(next)),
    stop: refresh.stop,
  };
}

test("a job of either kind appearing, going or changing changes the presence", () => {
  const none = whole({ jobs: false, running: false });
  assert.equal(presenceChanged(none, { ...none }), false);
  assert.equal(presenceChanged(none, { ...none, torrentJobs: true }), true);
  assert.equal(presenceChanged(none, { ...none, torrentRunning: true }), true);
  assert.equal(presenceChanged(none, { ...none, jobs: true }), true);
  assert.equal(presenceChanged(none, { ...none, revision: 1 }), true);
});

test("a torrent job made elsewhere reads the upload list once", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: false,
    running: false,
  });

  refresh.presence({ jobs: false, running: false, torrentJobs: true });
  assert.equal(reads, 1);
  clock.advance(PERIOD * 10);
  assert.equal(reads, 1, "no beat follows while nothing runs");
});

test("the upload list is read on a beat while a torrent hashes, and once when it settles", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: false,
    running: false,
    torrentJobs: true,
  });

  refresh.presence({
    jobs: false,
    running: false,
    torrentJobs: true,
    torrentRunning: true,
  });
  assert.equal(reads, 1, "the hashing starting reads once");
  clock.advance(PERIOD);
  assert.equal(reads, 2);
  refresh.presence({ jobs: false, running: false, torrentJobs: true });
  assert.equal(reads, 3, "the job settling reads once");
  clock.advance(PERIOD * 10);
  assert.equal(reads, 3, "the beat stops with the run");
});

test("a torrent change heard while the tab is hidden reads nothing until it shows", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(false);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: false,
    running: false,
  });

  refresh.presence({
    jobs: false,
    running: false,
    torrentJobs: true,
    torrentRunning: true,
  });
  clock.advance(PERIOD * 10);
  assert.equal(reads, 0, "nothing is read while hidden");
  page.show(true);
  assert.equal(reads, 1, "one read on return");
});

test("the upload list is not read on a beat while nothing runs", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  listRefresh(page, clock, () => reads++, { jobs: true, running: false });

  assert.equal(reads, 0, "the first presence is a baseline, not a change");
  assert.equal(clock.pendingCount(), 0);
  clock.advance(PERIOD * 10);
  assert.equal(reads, 0);
});

test("a presence change reads the upload list once", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: false,
    running: false,
  });

  refresh.presence({ jobs: false, running: false });
  assert.equal(reads, 0, "the same presence reads nothing");
  refresh.presence({ jobs: true, running: false });
  assert.equal(reads, 1);
  clock.advance(PERIOD * 10);
  assert.equal(reads, 1, "no beat follows while nothing runs");
});

test("the upload list is read on a beat while a run is under way, and once when it ends", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: true,
    running: false,
  });

  refresh.presence({ jobs: true, running: true });
  assert.equal(reads, 1, "the run starting reads once");
  clock.advance(PERIOD);
  assert.equal(reads, 2);
  refresh.presence({ jobs: false, running: true });
  assert.equal(reads, 2, "the beat covers a change while it runs on");
  clock.advance(PERIOD);
  assert.equal(reads, 3);

  refresh.presence({ jobs: true, running: false });
  assert.equal(reads, 4, "the run ending reads once");
  assert.equal(clock.pendingCount(), 0);
  clock.advance(PERIOD * 10);
  assert.equal(reads, 4);
});

test("a hidden tab is not read, and is read once when it shows again", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: true,
    running: true,
  });

  page.show(false);
  clock.advance(PERIOD * 10);
  refresh.presence({ jobs: true, running: false });
  refresh.presence({ jobs: true, running: true });
  assert.equal(
    reads,
    0,
    "neither the beat nor a presence change reads while hidden",
  );

  page.show(true);
  assert.equal(reads, 1);
  clock.advance(PERIOD);
  assert.equal(reads, 2, "the beat goes on while the run does");

  refresh.presence({ jobs: false, running: false });
  assert.equal(reads, 3);
  page.show(false);
  page.show(true);
  assert.equal(reads, 4, "a return reads once while nothing runs, too");
  clock.advance(PERIOD * 10);
  assert.equal(reads, 4);
});

test("a stopped refresh reads nothing and listens to nothing", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = listRefresh(page, clock, () => reads++, {
    jobs: true,
    running: true,
  });

  refresh.stop();
  assert.equal(clock.pendingCount(), 0);
  assert.equal(page.listenerCount(), 0);
  page.show(false);
  page.show(true);
  clock.advance(PERIOD * 10);
  assert.equal(reads, 0);
});

test("one list refresh reads each loaded page once, with one timer and one listener", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  const pages = createRefreshFanout();
  const reads = [0, 0, 0];
  const removers = reads.map((_, index) => pages.add(() => reads[index]++));
  const refresh = listRefresh(page, clock, pages.run, {
    jobs: true,
    running: false,
  });
  assert.equal(page.listenerCount(), 1);

  refresh.presence({ jobs: true, running: true });
  assert.deepEqual(reads, [1, 1, 1], "a presence change reads each page once");
  assert.equal(clock.pendingCount(), 1, "one timer for the whole list");
  assert.equal(
    page.listenerCount(),
    2,
    "the refresh and its beat, not one per page",
  );
  clock.advance(PERIOD);
  assert.deepEqual(reads, [2, 2, 2], "a beat reads each page once");

  removers[1]();
  clock.advance(PERIOD);
  assert.deepEqual(reads, [3, 2, 3], "a page gone is read no more");
});

test("a job changed or removed elsewhere while others stay reads an idle list once", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const idle = { jobs: true, running: false };
  const refresh = listRefresh(page, clock, () => reads++, idle);

  refresh.presence({ ...idle, revision: 1 });
  assert.equal(reads, 1, "a paused job cancelled elsewhere");
  refresh.presence({ ...idle, revision: 1 });
  assert.equal(reads, 1, "the same revision reads nothing");
  refresh.presence({ ...idle, revision: 2 });
  assert.equal(reads, 2, "one of several settled jobs removed elsewhere");
  assert.equal(clock.pendingCount(), 0, "and no beat follows");

  // Weaver started again counts from zero: another revision, so one read.
  refresh.presence({ ...idle, revision: 0 });
  assert.equal(reads, 3);

  page.show(false);
  refresh.presence({ ...idle, revision: 1 });
  assert.equal(reads, 3, "nothing is read while hidden");
  page.show(true);
  assert.equal(reads, 4, "one read on return");
});

test("a job changing while a run is under way adds no read to the beat", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const running = { jobs: true, running: true };
  const refresh = listRefresh(page, clock, () => reads++, running);

  refresh.presence({ ...running, revision: 1 });
  refresh.presence({ ...running, revision: 2 });
  assert.equal(reads, 0);
  clock.advance(PERIOD);
  assert.equal(reads, 1);
});

const DETAIL_PERIOD = 2_000;

test("a job that cannot move by itself is read on presence changes and on return, not on a beat", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = createUploadRefresh(
    () => reads++,
    DETAIL_PERIOD,
    page.visibility,
    clock.timers,
  );
  refresh.update(
    whole({ jobs: true, running: false }),
    postingChangesItself("PAUSED"),
  );

  clock.advance(DETAIL_PERIOD * 10);
  assert.equal(reads, 0);
  assert.equal(clock.pendingCount(), 0);

  refresh.update(
    whole({ jobs: true, running: true }),
    postingChangesItself("PAUSED"),
  );
  assert.equal(reads, 1, "a run started elsewhere reads the job once");
  refresh.update(
    whole({ jobs: false, running: false }),
    postingChangesItself("PAUSED"),
  );
  assert.equal(reads, 2, "a job removed elsewhere reads it once");

  page.show(false);
  refresh.update(
    whole({ jobs: true, running: false }),
    postingChangesItself("POSTED"),
  );
  assert.equal(reads, 2, "nothing while hidden");
  page.show(true);
  assert.equal(reads, 3, "once on return");
});

test("a job that can move by itself is polled, and a presence change adds no read", () => {
  const clock = fakeTimers();
  const page = fakeVisibility(true);
  let reads = 0;
  const refresh = createUploadRefresh(
    () => reads++,
    DETAIL_PERIOD,
    page.visibility,
    clock.timers,
  );
  refresh.update(
    whole({ jobs: true, running: true }),
    postingChangesItself("POSTING"),
  );
  clock.advance(DETAIL_PERIOD);
  assert.equal(reads, 1);
  refresh.update(
    whole({ jobs: true, running: false }),
    postingChangesItself("POSTING"),
  );
  assert.equal(reads, 1, "the beat covers it");

  // The poll found it posted: the beat stops, and nothing more is read.
  refresh.update(
    whole({ jobs: true, running: false }),
    postingChangesItself("POSTED"),
  );
  assert.equal(reads, 1);
  assert.equal(clock.pendingCount(), 0);
  clock.advance(DETAIL_PERIOD * 10);
  assert.equal(reads, 1);
});

test("the job page polls only a status that can move by itself", () => {
  const moving: UploadJobStatus[] = [
    "QUEUED",
    "HELD",
    "PREPARING",
    "POSTING",
    "CHECKING",
  ];
  const still: UploadJobStatus[] = ["PAUSED", "POSTED", "FAILED", "CANCELLED"];
  for (const status of moving) assert.equal(postingChangesItself(status), true);
  for (const status of still) assert.equal(postingChangesItself(status), false);
});

test("refused text offers Reset with no value saved at the layer", () => {
  assert.equal(offersReset("DEFAULTS", true), true);
  assert.equal(offersReset("BUILT_IN", true), true);
  assert.equal(offersReset("JOB", false), true);
  assert.equal(offersReset("PROFILE", false), false);
});

test("Reset clears refused text and its error, and follows the layer below", () => {
  // Nothing saved at the layer: the text and the error go, the layer is kept.
  const typed = { lineLength: "12", articleBytes: "700000" };
  assert.deepEqual(refusedNumbers(typed, EMPTY_LAYER), [
    { field: "lineLength", error: "range" },
  ]);
  const cleared = resetNumber("lineLength", typed, EMPTY_LAYER);
  assert.deepEqual(cleared.typed, { articleBytes: "700000" });
  assert.equal(cleared.layer, EMPTY_LAYER);
  assert.deepEqual(refusedNumbers(cleared.typed, cleared.layer), []);
  assert.equal(numberText("lineLength", cleared.typed.lineLength, null), "");

  // A saved value under refused text: both go.
  const saved = { ...EMPTY_LAYER, lineLength: 128 };
  const reset = resetNumber("lineLength", { lineLength: "x" }, saved);
  assert.deepEqual(reset.typed, {});
  assert.equal(reset.layer.lineLength, null);
  assert.deepEqual(refusedNumbers(reset.typed, reset.layer), []);
});
