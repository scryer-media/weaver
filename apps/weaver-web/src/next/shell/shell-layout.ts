// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import { androidApp, type AndroidForm } from "../../lib/android-bridge.ts";

/**
 * How the wide shell is laid out: its rail beside the page or in a drawer over
 * it, or the TV app's own rail and pages, drawn for a remote.
 */
export const ShellLayout = {
  Drawer: "drawer",
  Rail: "rail",
  Tv: "tv",
} as const;
export type ShellLayout = (typeof ShellLayout)[keyof typeof ShellLayout];

/** The CSS pixels a TV's page is wide, whatever density the device claims. */
export const TV_VIEWPORT_WIDTH = 1280;

/**
 * Gives the TV app's page its width, before anything is drawn. Every other
 * page keeps the viewport its document asks for.
 */
export function applyTvViewport(target: Document = document) {
  if (androidApp() !== "tv") return;
  target
    .querySelector('meta[name="viewport"]')
    ?.setAttribute("content", `width=${TV_VIEWPORT_WIDTH}`);
}

/**
 * The width from which the rail stands beside the page. The `wv-rail:` variant
 * in theme.css asks the same; the two change together, and a test holds them
 * to it.
 */
export const RAIL_MEDIA = "(width >= 64rem)";

export function shellLayoutOf(
  form: AndroidForm | null,
  wide: boolean,
): ShellLayout {
  if (form === "tv") return ShellLayout.Tv;
  return wide ? ShellLayout.Rail : ShellLayout.Drawer;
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
