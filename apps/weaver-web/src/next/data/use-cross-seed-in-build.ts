// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";

/**
 * Whether the server's build has cross-seeding, on or off: what its settings
 * panel is there for. Any other screen asks `useCrossSeedingOn`. It reads what
 * the shell read at start, so a caller adds no request of its own.
 */
export function useCrossSeedInBuild(): boolean {
  return useNextDataSelector((data) => data.crossSeedInBuild);
}
