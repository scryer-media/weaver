// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import { androidApp } from "./android-bridge.ts";

/**
 * A phone app held sideways: about 360px of height, where a bar fixed under
 * a list would leave the list room for less than two rows. The same height
 * as the `.wv-summary` rule in theme.css. A browser, and the TV app, never
 * see it.
 */
const SHORT = "(max-height: 480px)";

function subscribe(changed: () => void): () => void {
  if (androidApp() !== "phone") {
    return () => {};
  }
  const query = window.matchMedia(SHORT);
  query.addEventListener("change", changed);
  return () => query.removeEventListener("change", changed);
}

function isShort(): boolean {
  return androidApp() === "phone" && window.matchMedia(SHORT).matches;
}

/** Whether the phone app is short enough that bars move into the list. */
export function useShortPhone(): boolean {
  return useSyncExternalStore(subscribe, isShort, () => false);
}
