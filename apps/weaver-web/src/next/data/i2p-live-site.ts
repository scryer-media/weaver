// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { i2pSiteRoute } from "../../lib/i2p.ts";
import type { FailedRequest } from "../../lib/refusal.ts";

/** The I2P site that is open, whether or not its page is the one shown. */
export interface I2pLiveSite {
  host: string;
  /** The path it was opened at. Where its frame went from there is its own. */
  path: string;
  /** Tells one frame of it from the next: each start has another. */
  turn: number;
}

/** At most one site is open at a time, and none after a page load. */
export interface I2pLive {
  site: I2pLiveSite | null;
  shown: boolean;
  /** How many frames were started. */
  turns: number;
}

export const NO_I2P_LIVE: I2pLive = { site: null, shown: false, turns: 0 };

export type I2pLiveChange =
  /** Its page is shown. The one open goes on; any other takes its place. */
  | { kind: "SHOW"; host: string; path: string }
  /** Another page of Weaver is shown. */
  | { kind: "HIDE" }
  /** Start the frame of `host` over, if that is still the one open. */
  | { kind: "RELOAD"; host: string }
  | { kind: "CLOSE" };

export function i2pLive(now: I2pLive, change: I2pLiveChange): I2pLive {
  switch (change.kind) {
    case "SHOW": {
      const { host, path } = change;
      return i2pLiveIs(now.site, host, path)
        ? { ...now, shown: true }
        : started(now, host, path);
    }
    case "HIDE":
      return { ...now, shown: false };
    case "RELOAD":
      return now.site?.host !== change.host
        ? now
        : {
            ...started(now, now.site.host, now.site.path),
            shown: now.shown,
          };
    case "CLOSE":
      return { ...now, site: null, shown: false };
  }
}

function started(now: I2pLive, host: string, path: string): I2pLive {
  const turn = now.turns + 1;
  return { site: { host, path, turn }, shown: true, turns: turn };
}

/** Whether `site` is the one open at `path` of `host`. */
export function i2pLiveIs(
  site: I2pLiveSite | null,
  host: string,
  path: string,
): site is I2pLiveSite {
  return site !== null && site.host === host && site.path === path;
}

const LIST = "/i2p-browsing";

/** Where the navigation leads: the open site, or the list. */
export function i2pBrowsingTo(site: I2pLiveSite | null): string {
  return site === null ? LIST : i2pSiteRoute(site.host, site.path);
}

/** What the daemon opened a site with. */
export interface I2pSiteOpened {
  host: string;
  pass: string;
  scripts: boolean;
}

/** What came of asking the daemon to open the site of one `turn`. */
export interface I2pLiveOpened {
  turn: number;
  opened: I2pSiteOpened | null;
  error: FailedRequest | null;
}

/**
 * `now` after the daemon answered for `turn`. The same pass leaves the frame
 * as it is, and so does no answer; another pass is another frame.
 */
export function i2pLiveAnswered(
  now: I2pLiveOpened | null,
  turn: number,
  answer:
    { ok: true; opened: I2pSiteOpened } | { ok: false; error: FailedRequest },
): I2pLiveOpened {
  const before = now !== null && now.turn === turn ? now.opened : null;
  return answer.ok
    ? { turn, opened: answer.opened, error: null }
    : { turn, opened: before, error: answer.error };
}
