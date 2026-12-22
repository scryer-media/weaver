// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "./android-bridge.ts";

/**
 * The parts of the page that keep their text and controls clear of a TV's
 * edges while their ground runs to them. theme.css insets each by the two
 * `--wv-safe-*` properties, which only the TV app's page gives a size.
 */
export type SafePart =
  "rail" | "header" | "page" | "footer" | "overlay" | "screen";

/** The class that insets `part` in the TV app; none in any other browser. */
export function tvSafe(part: SafePart): string | undefined {
  return androidApp() === "tv" ? `wv-safe-${part}` : undefined;
}

/** How far a menu placed by script stays from the top and bottom of the window. */
export function menuMargin(usual: number): number {
  if (androidApp() !== "tv") return usual;
  const inset = parseFloat(
    getComputedStyle(document.documentElement).getPropertyValue("--wv-safe-y"),
  );
  return Number.isNaN(inset) ? usual : Math.max(usual, inset);
}
