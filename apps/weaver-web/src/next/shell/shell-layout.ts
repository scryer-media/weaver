// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import { androidApp, type AndroidForm } from "../../lib/android-bridge.ts";

/** Where the wide shell keeps its rail: always beside the page, or in a drawer over it. */
export const ShellLayout = {
  Drawer: "drawer",
  Rail: "rail",
} as const;
export type ShellLayout = (typeof ShellLayout)[keyof typeof ShellLayout];

/**
 * The width from which the rail stands beside the page, and the page that has
 * it at any width: the TV app's. The `wv-rail:` variant in theme.css asks the
 * same two; they change together, and a test holds them to it.
 */
export const RAIL_MEDIA = "(width >= 64rem)";
export const RAIL_ALWAYS = '[data-weaver-android="tv"]';

export function shellLayoutOf(
  form: AndroidForm | null,
  wide: boolean,
): ShellLayout {
  return form === "tv" || wide ? ShellLayout.Rail : ShellLayout.Drawer;
}

function subscribe(changed: () => void): () => void {
  const query = window.matchMedia(RAIL_MEDIA);
  query.addEventListener("change", changed);
  return () => query.removeEventListener("change", changed);
}

const current = (): ShellLayout =>
  shellLayoutOf(androidApp(), window.matchMedia(RAIL_MEDIA).matches);

/** The wide shell's layout now. */
export function useShellLayout(): ShellLayout {
  return useSyncExternalStore(subscribe, current, () => ShellLayout.Rail);
}
