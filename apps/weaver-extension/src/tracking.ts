// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { LocalItems, Store } from "./store.ts";
import type { Answer } from "./weaver.ts";

/** The items sent whose end is told of. */

export interface Tracked {
  id: number;
  name: string;
  /** Epoch milliseconds. */
  since: number;
  /** The last answer did not have it. */
  missed: boolean;
}

export const MAX_TRACKED = 50;
export const TRACKED_MS = 24 * 60 * 60_000;

export type Fate = "running" | "done" | "failed" | "gone";

const FATES = {
  AWAITING_QUEUE_SCRIPTS: "running",
  QUEUED: "running",
  DOWNLOADING: "running",
  FETCHING_REPAIR_DATA: "running",
  FINALIZING_DOWNLOAD: "running",
  CHECKING: "running",
  VERIFYING: "running",
  REPAIRING: "running",
  EXTRACTING: "running",
  FINALIZING: "running",
  POST_PROCESSING: "running",
  PAUSED: "running",
  FETCHING_METADATA: "running",
  CHECKING_FILES: "running",
  STALLED: "running",
  COMPLETED: "done",
  // A torrent that seeds has all of its files.
  SEEDING: "done",
  FAILED: "failed",
} as const satisfies Record<string, Fate>;

function isState(state: unknown): state is keyof typeof FATES {
  return typeof state === "string" && Object.hasOwn(FATES, state);
}

/**
 * The one reading of an item's state as Weaver sends it; undefined is an item
 * it does not have. One not known says of no end, so it is on its way.
 */
export function toFate(state: unknown): Fate {
  if (state === undefined) return "gone";
  return isState(state) ? FATES[state] : "running";
}

/** On when it was never switched. */
export function trackingWanted(held: boolean | null): boolean {
  return held !== false;
}

export function recent(held: readonly Tracked[], now: number): Tracked[] {
  return held.filter(({ since }) => now >= since && now - since < TRACKED_MS);
}

/** Newest first, so that the oldest is dropped. */
export function track(held: readonly Tracked[], item: Tracked): Tracked[] {
  return [item, ...held.filter(({ id }) => id !== item.id)].slice(
    0,
    MAX_TRACKED,
  );
}

export interface Ended {
  id: number;
  name: string;
  how: "done" | "failed";
}

/**
 * What is still tracked, and what is told of, after an answer for `asked`. An
 * item on its way from the queue to history can be in neither for a moment,
 * so it is gone only once two answers in a row do not have it.
 */
export function settle(
  held: readonly Tracked[],
  asked: readonly number[],
  states: ReadonlyMap<number, unknown>,
): { kept: Tracked[]; ended: Ended[] } {
  const kept: Tracked[] = [];
  const ended: Ended[] = [];
  const waiting = new Set(asked);
  for (const item of held) {
    const { id, name } = item;
    if (!waiting.has(id)) {
      kept.push(item);
      continue;
    }
    const fate = toFate(states.get(id));
    switch (fate) {
      case "running":
        kept.push(item.missed ? { ...item, missed: false } : item);
        break;
      case "done":
      case "failed":
        ended.push({ id, name, how: fate });
        break;
      case "gone":
        if (!item.missed) kept.push({ ...item, missed: true });
        break;
    }
  }
  return { kept, ended };
}

/** Whether the alarm that checks them is there. */
export function alarmWanted(held: readonly Tracked[] | null): boolean {
  return held !== null && held.length > 0;
}

const NOTICE = "item:";

export function noticeId(id: number): string {
  return `${NOTICE}${id}`;
}

/** The item a notification is about; null for one about no item. */
export function noticeItem(notice: string): number | null {
  const [, digits] = /^item:(\d{1,16})$/.exec(notice) ?? [];
  const id = Number(digits);
  return digits !== undefined && Number.isSafeInteger(id) ? id : null;
}

/** An item's own page in the web app of the Weaver at `base`. */
export function itemPage(base: string, id: number): string {
  return `${base}/jobs/${id}`;
}

/** The one writer of the items tracked, one change at a time. */
export class TrackBook {
  readonly #local: Store<LocalItems>;
  readonly #now: () => number;
  #last: Promise<unknown> = Promise.resolve();

  constructor(local: Store<LocalItems>, now: () => number) {
    this.#local = local;
    this.#now = now;
  }

  add(id: number, name: string): Promise<void> {
    return this.#next(async (held) => {
      const wanted =
        trackingWanted(await this.#local.get("notifyEnds")) &&
        (await this.#local.get("link")) !== null;
      if (!wanted) return;
      const now = this.#now();
      await this.#local.set({
        tracked: track(recent(held, now), {
          id,
          name,
          since: now,
          missed: false,
        }),
      });
    });
  }

  clear(): Promise<void> {
    return this.#next(() => this.#local.remove("tracked"));
  }

  /** Ask once for all of them. The answer is what to tell of, each once. */
  async check(
    read: (ids: number[]) => Promise<Answer<Map<number, unknown>>>,
  ): Promise<Ended[]> {
    const asked = await this.#next(async (held) => {
      const kept = recent(held, this.#now());
      if (kept.length !== held.length) await this.#local.set({ tracked: kept });
      return kept.map(({ id }) => id);
    });
    if (asked.length === 0) return [];
    const answer = await read(asked);
    if (answer.kind !== "ok") return [];
    return this.#next(async (held) => {
      const { kept, ended } = settle(held, asked, answer.data);
      // Out of the list before it is told of: no later check finds it there.
      if (
        kept.length !== held.length ||
        kept.some((item, at) => item !== held[at])
      ) {
        await this.#local.set({ tracked: kept });
      }
      return ended;
    });
  }

  #next<T>(work: (held: Tracked[]) => Promise<T>): Promise<T> {
    const turn = this.#last.then(async () =>
      work((await this.#local.get("tracked")) ?? []),
    );
    this.#last = turn.catch(() => undefined);
    return turn;
  }
}
