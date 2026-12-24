// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/*
 * Whether the page runs inside the iOS app. The app draws its web view under
 * the status bar and the home indicator, and says so by the suffix it adds to
 * the user agent.
 */

const USER_AGENT_SUFFIX = / WeaverIOS\/1$/;

/** Whether `userAgent` is the iOS app's. */
export function isIosAppAgent(userAgent: string): boolean {
  return USER_AGENT_SUFFIX.test(userAgent);
}

/** Whether the page runs inside the iOS app. */
export function iosApp(): boolean {
  return typeof navigator !== "undefined" && isIosAppAgent(navigator.userAgent);
}

/** The viewport of a page that is drawn to every edge of the screen. */
export const EDGE_TO_EDGE_VIEWPORT =
  "width=device-width, initial-scale=1.0, viewport-fit=cover";

/**
 * Lets the iOS app's page reach every edge, before anything is drawn, so its
 * own safe-area padding is what keeps it clear of the bars. Every other page
 * keeps the viewport its document asks for.
 */
export function applyIosViewport(target: Document = document) {
  if (!iosApp()) return;
  target
    .querySelector('meta[name="viewport"]')
    ?.setAttribute("content", EDGE_TO_EDGE_VIEWPORT);
}
