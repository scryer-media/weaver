// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useSyncExternalStore } from "react";
import { usePhone } from "./use-phone";
import { useTouchLayout } from "./use-touch-layout";

/**
 * The tablet's panes, measured on the content beside the 88px rail, and never
 * below 30rem of height. A list and the open job need 54rem; a settings list
 * and its screen 40rem. Media queries count rem from the browser's 16px.
 */
const JOB_PANES = "(min-width: 59.5rem) and (min-height: 30rem)";
const SETTINGS_PANES = "(min-width: 45.5rem) and (min-height: 30rem)";

function useQuery(query: string): boolean {
  return useSyncExternalStore(
    (changed) => {
      const list = window.matchMedia(query);
      list.addEventListener("change", changed);
      return () => list.removeEventListener("change", changed);
    },
    () => window.matchMedia(query).matches,
    () => false,
  );
}

/** Whether the touch layout is drawn with the rail rather than a bottom bar. */
export function useTablet(): boolean {
  const touch = useTouchLayout();
  const phone = usePhone();
  return touch && !phone;
}

/** Whether a list and its open job stand side by side. */
export function useJobPanes(): boolean {
  const tablet = useTablet();
  const wide = useQuery(JOB_PANES);
  return tablet && wide;
}

/**
 * How Settings stands beside its list: "wide" with a 300px list, "narrow"
 * with a 232px one, null for one pane.
 */
export function useSettingsPanes(): "wide" | "narrow" | null {
  const tablet = useTablet();
  const wide = useQuery(JOB_PANES);
  const fits = useQuery(SETTINGS_PANES);
  if (!tablet || !fits) return null;
  return wide ? "wide" : "narrow";
}
