// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";

/**
 * Whether what sets up or polls feeds shows: only on a server whose build has
 * RSS feeds. The one way any screen asks, as `useCrossSeedInBuild` is.
 */
export function useRssInBuild(): boolean {
  return useNextDataSelector((data) => data.rssInBuild);
}
