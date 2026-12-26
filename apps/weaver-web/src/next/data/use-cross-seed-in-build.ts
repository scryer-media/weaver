// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";

/**
 * Whether what makes, searches for or sets up cross-seeds shows: only on a
 * server whose build has cross-seeding. Cross-seeds already there are listed
 * either way. The one way any screen asks: it reads what the shell read at
 * start, so a caller adds no request of its own.
 */
export function useCrossSeedInBuild(): boolean {
  return useNextDataSelector((data) => data.crossSeedInBuild);
}
