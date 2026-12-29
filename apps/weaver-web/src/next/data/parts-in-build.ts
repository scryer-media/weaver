// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ConsumerKind } from "../../lib/networking.ts";

/** The parts a server's build may be without. */
export interface PartsInBuild {
  crossSeedInBuild: boolean;
  searchInBuild: boolean;
  rssInBuild: boolean;
  i2pBrowsingInBuild: boolean;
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
    i2pBrowsingInBuild: parts?.i2pBrowsingInBuild ?? true,
  };
}

/** Whether I2P sites can be browsed; unknown until the server has said. */
export type I2pBrowsingPresence = "ON" | "OFF" | "UNKNOWN";

export function i2pBrowsingPresence(
  inBuild: boolean,
  enabled: boolean | undefined,
): I2pBrowsingPresence {
  if (!inBuild) return "OFF";
  if (enabled === undefined) return "UNKNOWN";
  return enabled ? "ON" : "OFF";
}

/** Whether the navigation lists the I2P Browsing page. */
export function i2pBrowsingListed(presence: I2pBrowsingPresence): boolean {
  return presence === "ON";
}

/** Whether what owns a route can run at all in the server's build. */
export function consumerInBuild(
  kind: ConsumerKind,
  parts: Pick<
    PartsInBuild,
    "rssInBuild" | "searchInBuild" | "i2pBrowsingInBuild"
  >,
): boolean {
  switch (kind) {
    case "RSS":
      return parts.rssInBuild;
    case "CROSS_SEED_SEARCH":
      return parts.searchInBuild;
    case "I2P_BROWSING":
      return parts.i2pBrowsingInBuild;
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
