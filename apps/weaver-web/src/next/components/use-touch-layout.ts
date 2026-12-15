// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";

/**
 * The touch layout: where controls are drawn for a finger and lists are
 * cards. The same media query as the `wv-touch:` variant in theme.css; the
 * two change together, and a test holds them to it.
 *
 * `usePhone` stays for what only a phone has: the bottom bar, the single
 * column and full-width sheets.
 */
export const TOUCH_MEDIA = "(width < 40rem)";

function subscribe(changed: () => void): () => void {
  const query = window.matchMedia(TOUCH_MEDIA);
  query.addEventListener("change", changed);
  return () => query.removeEventListener("change", changed);
}

function isTouchLayout(): boolean {
  return window.matchMedia(TOUCH_MEDIA).matches;
}

/** Whether the page is in the touch layout now. */
export function useTouchLayout(): boolean {
  return useSyncExternalStore(subscribe, isTouchLayout, () => false);
}
