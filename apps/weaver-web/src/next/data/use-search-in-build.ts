// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";

/**
 * Whether the server's build has search sources. The one way any screen asks,
 * as `useCrossSeedInBuild` is.
 */
export function useSearchInBuild(): boolean {
  return useNextDataSelector((data) => data.searchInBuild);
}

/** Whether what searches for cross-seeds shows: a search takes both parts. */
export function useCrossSeedSearchInBuild(): boolean {
  return useNextDataSelector(
    (data) => data.crossSeedInBuild && data.searchInBuild,
  );
}
