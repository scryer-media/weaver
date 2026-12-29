// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Translate } from "@/lib/context/translate-context";
import { knownLabel } from "../../i18n/labels.ts";

/** Why a feed's last poll got no answer, as the daemon names it. */
export type RssFeedFault =
  | "NO_ROUTE"
  | "ROUTES_CHANGING"
  | "NAME_UNRESOLVED"
  | "ADDRESS_REFUSED"
  | "TLS_FAILED"
  | "TIMED_OUT"
  | "CONNECTION_FAILED"
  | "BAD_URL"
  | "I2P_HOST_OFF_I2P"
  | "OTHER_HOST_ON_I2P"
  | "HTTPS_ON_I2P"
  | "NOT_A_FEED"
  | "HTTP_STATUS"
  | "UNREAD"
  | "SECRET_UNAVAILABLE"
  | "SCRIPT_FAILED"
  | "STORAGE_FAILED"
  | "UNKNOWN";

export const FEED_FAULT_LABELS: Record<RssFeedFault, string> = {
  NO_ROUTE: "next.crossSeed.reason.NO_NETWORK",
  ROUTES_CHANGING: "next.crossSeed.status.ROUTES_CHANGING",
  NAME_UNRESOLVED: "next.crossSeed.status.NAME_UNRESOLVED",
  ADDRESS_REFUSED: "next.crossSeed.status.ADDRESS_REFUSED",
  TLS_FAILED: "next.crossSeed.status.TLS_FAILED",
  TIMED_OUT: "next.scriptRuns.status.timedOut",
  CONNECTION_FAILED: "next.crossSeed.status.CONNECTION_FAILED",
  BAD_URL: "next.crossSeed.status.BAD_URL",
  I2P_HOST_OFF_I2P: "next.crossSeed.status.I2P_HOST_OFF_I2P",
  OTHER_HOST_ON_I2P: "next.crossSeed.status.OTHER_HOST_ON_I2P",
  HTTPS_ON_I2P: "next.crossSeed.status.HTTPS_ON_I2P",
  NOT_A_FEED: "next.crossSeed.status.NOT_A_FEED",
  HTTP_STATUS: "next.crossSeed.status.REFUSED",
  UNREAD: "next.crossSeed.status.UNREAD",
  SECRET_UNAVAILABLE: "next.crossSeed.status.SECRET_SEALED",
  SCRIPT_FAILED: "next.rss.fault.SCRIPT_FAILED",
  STORAGE_FAILED: "next.i2p.blocked.storage",
  UNKNOWN: "next.networking.state.unknown",
};

/** What a feed's last poll failed for, by its code; null when it did not fail. */
export function feedFailureText(
  t: Translate,
  feed: { lastFault?: RssFeedFault | null },
): string | null {
  return feed.lastFault == null
    ? null
    : knownLabel(t, FEED_FAULT_LABELS, feed.lastFault);
}
