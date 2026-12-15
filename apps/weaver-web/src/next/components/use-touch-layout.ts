// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";

/**
 * The touch layout: where controls are drawn for a finger and lists are
 * cards. A phone (under 40rem, whatever the pointer) and a tablet (a coarse
 * primary pointer) have it; the TV app never does, whatever its size. The
 * same media query and the same exclusion as the `wv-touch:` variant in
 * theme.css; the two change together, and a test holds them to it.
 *
 * `usePhone` stays for what only a phone has: the bottom bar, the single
 * column and full-width sheets.
 */
export const TOUCH_MEDIA = "(width < 40rem), (pointer: coarse)";

/** The page the touch layout never applies to: the TV app's. */
export const TOUCH_EXCLUDED = '[data-weaver-android="tv"]';

/** Whether a page with this root, answering this query, is in the touch layout. */
export function touchLayoutOf(
  matches: boolean,
  root: { matches: (selector: string) => boolean },
): boolean {
  return matches && !root.matches(TOUCH_EXCLUDED);
}

function subscribe(changed: () => void): () => void {
  const query = window.matchMedia(TOUCH_MEDIA);
  query.addEventListener("change", changed);
  return () => query.removeEventListener("change", changed);
}

function isTouchLayout(): boolean {
  return touchLayoutOf(
    window.matchMedia(TOUCH_MEDIA).matches,
    document.documentElement,
  );
}

/** Whether the page is in the touch layout now. */
export function useTouchLayout(): boolean {
  return useSyncExternalStore(subscribe, isTouchLayout, () => false);
}
