// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { classifyLink } from "./links.ts";
import { DEFAULT_OPTIONS, type SendItem, type SendOptions } from "./send.ts";

/** The view that asks how to send: what it holds, and what changes it. */

export type Categories =
  { kind: "loading" } | { kind: "ready"; names: string[] } | { kind: "failed" };

export type AskState =
  | { kind: "choosing"; categories: Categories; options: SendOptions }
  | { kind: "sent"; options: SendOptions }
  | { kind: "cancelled" };

export type AskEvent =
  | { kind: "categories"; categories: Categories }
  | { kind: "category"; name: string | null }
  | { kind: "paused"; paused: boolean }
  | { kind: "send" }
  | { kind: "cancel" };

export const ASKING: AskState = {
  kind: "choosing",
  categories: { kind: "loading" },
  options: DEFAULT_OPTIONS,
};

function offers(categories: Categories, name: string | null): boolean {
  return (
    name === null ||
    (categories.kind === "ready" && categories.names.includes(name))
  );
}

export function nextAsk(state: AskState, event: AskEvent): AskState {
  // Sent and cancelled are the end.
  if (state.kind !== "choosing") return state;
  const { categories, options } = state;
  switch (event.kind) {
    case "categories": {
      const category = offers(event.categories, options.category)
        ? options.category
        : null;
      return {
        ...state,
        categories: event.categories,
        options: { ...options, category },
      };
    }
    case "category":
      return offers(categories, event.name)
        ? { ...state, options: { ...options, category: event.name } }
        : state;
    case "paused":
      return { ...state, options: { ...options, paused: event.paused } };
    case "send":
      return { kind: "sent", options };
    case "cancel":
      return { kind: "cancelled" };
  }
}

/** Weaver adds torrents paused, and not NZBs: offered when all are torrents. */
export function canAddPaused(items: readonly SendItem[]): boolean {
  return items.every(({ url }) => {
    const kind = classifyLink(url);
    return kind === "magnet" || kind === "torrent";
  });
}

export const CATEGORIES_FRESH_MS = 5 * 60_000;

/** The category names held, while they are recent enough. */
export function freshCategories(
  held: { at: number; names: string[] } | null,
  now: number,
): string[] | null {
  return held !== null && now >= held.at && now - held.at < CATEGORIES_FRESH_MS
    ? held.names
    : null;
}
