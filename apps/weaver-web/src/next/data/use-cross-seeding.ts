// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";
import type { PartPresence } from "./parts-in-build";

/** Whether cross-seeding is on, for a screen that draws each answer apart. */
export function useCrossSeedingPresence(): PartPresence {
  return useNextDataSelector((data) => data.crossSeeding);
}

/**
 * Whether what makes, searches for or lists cross-seeds shows: only on a
 * server whose build has cross-seeding and has it turned on. The one way any
 * screen but its settings asks: those ask `useCrossSeedInBuild`.
 */
export function useCrossSeedingOn(): boolean {
  return useCrossSeedingPresence() === "ON";
}

/** Whether what searches for cross-seeds shows: it takes search sources too. */
export function useCrossSeedSearchOn(): boolean {
  return useNextDataSelector(
    (data) => data.crossSeeding === "ON" && data.searchInBuild,
  );
}
