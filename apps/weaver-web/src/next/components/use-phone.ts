// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";

/**
 * Below Tailwind's `sm` (40rem): the width a phone is held at, where `max-sm:`
 * utilities apply. The one breakpoint a component asks about when its phone
 * markup is a different tree rather than different classes, so the two never
 * disagree about which side of the line the page is on.
 */
export const PHONE_QUERY = "not all and (min-width: 40rem)";

function subscribe(changed: () => void): () => void {
  const query = window.matchMedia(PHONE_QUERY);
  query.addEventListener("change", changed);
  return () => query.removeEventListener("change", changed);
}

function isPhone(): boolean {
  return window.matchMedia(PHONE_QUERY).matches;
}

/** Whether the page is at phone width now. */
export function usePhone(): boolean {
  return useSyncExternalStore(subscribe, isPhone, () => false);
}
