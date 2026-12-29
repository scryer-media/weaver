// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ConsumerKind } from "../../lib/networking.ts";

/** The parts a server's build may be without. */
export interface PartsInBuild {
  crossSeedInBuild: boolean;
  searchInBuild: boolean;
  rssInBuild: boolean;
}

/** What the version read says of them. */
export interface PartsAnswer {
  settings: { torrent: PartsInBuild };
}

/** The parts the build has. An answer not here yet takes nothing away. */
export function partsInBuild(answer: PartsAnswer | undefined): PartsInBuild {
  const parts = answer?.settings.torrent;
  return {
    crossSeedInBuild: parts?.crossSeedInBuild ?? true,
    searchInBuild: parts?.searchInBuild ?? true,
    rssInBuild: parts?.rssInBuild ?? true,
  };
}

/** Whether what owns a route can run at all in the server's build. */
export function consumerInBuild(
  kind: ConsumerKind,
  parts: Pick<PartsInBuild, "rssInBuild" | "searchInBuild">,
): boolean {
  switch (kind) {
    case "RSS":
      return parts.rssInBuild;
    case "CROSS_SEED_SEARCH":
      return parts.searchInBuild;
    case "SERVER":
    case "SERVER_POSTING":
    case "OUTBOUND":
    case "SIGN_IN":
    case "SHARE":
    case "SHARE_DISCOVERY":
    case "TORRENT_DEFAULT":
    case "TORRENT_CATEGORY":
    case "TORRENT_TRACKER":
      return true;
  }
}
