// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { i2pSiteFrameUrl, i2pSiteRoute } from "../../lib/i2p.ts";
import type { FailedRequest } from "../../lib/refusal.ts";
import {
  I2P_COLORS_DEFAULT,
  type I2pColorScheme,
  type I2pLook,
  type I2pSiteColors,
} from "./i2p-colors.ts";

/** What the daemon opened a site with. */
export interface I2pSiteOpened {
  host: string;
  pass: string;
  scripts: boolean;
}

/** A page of an I2P site: its path and query, on its host. */
export interface I2pSitePlace {
  host: string;
  path: string;
}

/** What a tab's history leads to. */
export type I2pEntry = { kind: "BOOK" } | ({ kind: "SITE" } & I2pSitePlace);

/** Where Weaver sends a tab's frame, until a page of the site is in. */
export type I2pGoing = {
  path: string;
  /** The frame starts there: it is another one, and is not sent. */
  starts: boolean;
} & (
  | /** To the entry of the history at `index`. */ {
      kind: "ENTRY";
      index: number;
      /** Not before the daemon was asked to show the page it kept of it. */
      waits: boolean;
    }
    /** To an address the operator gave. */
  | { kind: "ADDRESS" }
  /** Off a page of Weaver's own, which is none of the site's. */
  | { kind: "RETURN" }
);

/** The I2P site that a tab is on, whether or not the tab is the one shown. */
export interface I2pLiveSite {
  host: string;
  /** Tells one asking of the daemon to open it from the next. */
  turn: number;
  going: I2pGoing | null;
  /** A page of it was in. */
  arrived: boolean;
  /** Where it was last returned to, until a page of the site is in. */
  returned: string | null;
  /** What the daemon opened it with; null until then. */
  opened: I2pSiteOpened | null;
  /** Why the daemon did not open it, when last asked. */
  error: FailedRequest | null;
  /** The path its frame started at. Another needs another frame. */
  from: string;
  /** Its frame had a page in. */
  loaded: boolean;
  /** Its frame set out for a page that is not in yet. */
  loading: boolean;
  /** How many pages were in, and whether the daemon is to tell of the last. */
  loads: number;
  unread: boolean;
  /**
   * How many pages its frame set out for under its pass: as last told, and as
   * the daemon had it when the last page was in.
   */
  told: number;
  counted: number;
  /** How often it told that a torrent may be held for it. */
  holds: number;
  /** The icon that the page it is on names, by its path and query. */
  icon: string | null;
  /** The address of an icon that could not be shown. */
  iconFailed: string | null;
}

export interface I2pTab {
  id: number;
  /** Which of the session's frames it is to the daemon. */
  slot: number;
  /** Where it was, the oldest first. */
  entries: readonly I2pEntry[];
  /** Which of them it is on. */
  index: number;
  /** The site of that entry; null on the address book. */
  site: I2pLiveSite | null;
}

/** The I2P browser. It has no tab before it is first shown. */
export interface I2pLive {
  tabs: readonly I2pTab[];
  /** The tab that is active, by its id. */
  active: number | null;
  /** The page load of Weaver's own that shows it; null while another does. */
  route: string | null;
  /** The last tab's id. */
  ids: number;
  /** How many times the daemon was asked to open a site. */
  turns: number;
  /** What every site is opened in. */
  look: I2pLook;
}

export const NO_I2P_LIVE: I2pLive = {
  tabs: [],
  active: null,
  route: null,
  ids: 0,
  turns: 0,
  look: { colors: I2P_COLORS_DEFAULT, scheme: "DARK" },
};

/** How many tabs there can be, as the daemon has it. */
export const I2P_TABS_MAX = 8;

/** How many entries the history of a tab keeps. */
export const I2P_PAGES_MAX = 100;

export type I2pLiveChange =
  /**
   * Weaver's page at `route` shows the browser. `to` is what its address
   * names, which the active tab goes to unless the address `follows` it.
   */
  | {
      kind: "SHOW";
      route: string;
      to: I2pSitePlace | null;
      follows: boolean;
    }
  /** Another page of Weaver is shown. */
  | { kind: "HIDE" }
  | { kind: "OPEN" }
  | { kind: "ACTIVATE"; tab: number }
  | { kind: "CLOSE"; tab: number }
  | { kind: "CLOSE_ALL" }
  /** Open `host` under other passes, in each tab that is on it. */
  | { kind: "REOPEN"; host: string }
  /** Open every site under other passes, in other colours. */
  | { kind: "COLORS"; colors: I2pSiteColors }
  | { kind: "SCHEME"; scheme: I2pColorScheme }
  /** The operator's moves in the active tab. */
  | { kind: "BACK" }
  | { kind: "FORWARD" }
  | { kind: "RELOAD" }
  | ({ kind: "GO"; tab: number } & I2pSitePlace)
  /** Its frame shows a page of Weaver's own, which leads nowhere. */
  | { kind: "RETURN"; tab: number }
  /** And that page told that a torrent may be held for it. */
  | { kind: "HELD"; tab: number }
  /** What came of asking the daemon to open the site of `turn`. */
  | {
      kind: "ANSWERED";
      turn: number;
      answer:
        | { ok: true; opened: I2pSiteOpened }
        | { ok: false; error: FailedRequest };
    }
  /** The frame of `tab` under `pass` set out for a page. */
  | { kind: "TRANSITION"; tab: number; pass: string; count: number }
  /** The daemon answered on the page that the frame of `tab` waits for. */
  | { kind: "REVISITED"; tab: number }
  /** It has a page in. */
  | { kind: "LOADED"; tab: number; pass: string }
  /** The page it is on as the daemon has it, or null if it knows of none. */
  | {
      kind: "REPORTED";
      tab: number;
      pass: string;
      page: string | null;
      icon: string | null;
      /** Null if it did not tell. */
      transitions: number | null;
    }
  | { kind: "ICON_FAILED"; tab: number; address: string };

export function i2pLive(now: I2pLive, change: I2pLiveChange): I2pLive {
  switch (change.kind) {
    case "SHOW": {
      const { route, to, follows } = change;
      if (now.tabs.length === 0) {
        return { ...added(now, to), route };
      }
      const on = i2pTabPlace(i2pActiveTab(now));
      const there =
        to === null || (on?.host === to.host && on.path === to.path);
      return {
        ...(follows || there
          ? now
          : changed(now, now.active, (tab, turn) => gone(tab, to, turn))),
        route,
      };
    }
    case "HIDE":
      return { ...now, route: null };
    case "OPEN":
      return now.tabs.length < I2P_TABS_MAX ? added(now, null) : now;
    case "ACTIVATE":
      return now.tabs.some(({ id }) => id === change.tab)
        ? { ...now, active: change.tab }
        : now;
    case "CLOSE":
      return closed(now, change.tab);
    case "CLOSE_ALL":
      return { ...now, tabs: [], active: null };
    case "REOPEN":
      return reopened(now, ({ host }) => host === change.host);
    case "COLORS":
      return now.look.colors === change.colors
        ? now
        : seenIn(now, { ...now.look, colors: change.colors });
    case "SCHEME":
      return now.look.scheme === change.scheme
        ? now
        : seenIn(now, { ...now.look, scheme: change.scheme });
    case "BACK":
    case "FORWARD": {
      const by = change.kind === "BACK" ? -1 : 1;
      return changed(now, now.active, (tab, turn) =>
        i2pTabWaits(tab) ? tab : stepped(tab, heading(tab) + by, turn, true),
      );
    }
    case "RELOAD":
      // The pass may have ended: another starts another frame.
      return changed(now, now.active, (tab, turn) => {
        const { site } = stepped(tab, tab.index, turn, false);
        return site === null ? tab : { ...tab, site: asked(site, turn) };
      });
    case "GO":
      return changed(now, change.tab, (tab, turn) => gone(tab, change, turn));
    case "RETURN":
      return changed(now, change.tab, returned);
    case "HELD":
      return changedSite(
        changed(now, change.tab, returned),
        change.tab,
        (site) => ({ ...site, loading: false, holds: site.holds + 1 }),
      );
    case "ANSWERED": {
      const tab = now.tabs.find(({ site }) => site?.turn === change.turn);
      return changed(now, tab?.id ?? null, (tab) =>
        answered(tab, change.answer),
      );
    }
    case "TRANSITION":
      return changedSite(now, change.tab, (site) =>
        site.opened?.pass === change.pass
          ? {
              ...site,
              told: change.count,
              // One told of late is of the page that is in. Until the daemon
              // has said which was the last, none is known to be another.
              loading:
                site.loading || (!site.unread && change.count > site.counted),
            }
          : site,
      );
    case "REVISITED":
      return changedSite(now, change.tab, sentOn);
    case "LOADED":
      return changedSite(now, change.tab, (site) =>
        site.opened?.pass === change.pass
          ? {
              ...site,
              loaded: true,
              // What came in while a move waits is not what it leads to.
              loading: i2pSiteWaits(site),
              loads: site.loads + 1,
              unread: !i2pSiteWaits(site),
            }
          : site,
      );
    case "REPORTED":
      return changed(now, change.tab, (tab) =>
        tab.site?.opened?.pass === change.pass && !i2pSiteWaits(tab.site)
          ? reported(tab, tab.site, change)
          : tab,
      );
    case "ICON_FAILED":
      return changedSite(now, change.tab, (site) => ({
        ...site,
        iconFailed: change.address,
      }));
  }
}

/** With the tab of `id` changed. `turn` is the next asking of the daemon. */
function changed(
  now: I2pLive,
  id: number | null,
  change: (tab: I2pTab, turn: number) => I2pTab,
): I2pLive {
  const turn = now.turns + 1;
  const tab = now.tabs.find((tab) => tab.id === id);
  if (tab === undefined) return now;
  const next = change(tab, turn);
  if (next === tab) return now;
  return {
    ...now,
    tabs: now.tabs.map((other) => (other === tab ? next : other)),
    turns: next.site?.turn === turn ? turn : now.turns,
  };
}

function changedSite(
  now: I2pLive,
  id: number,
  change: (site: I2pLiveSite, turn: number) => I2pLiveSite,
): I2pLive {
  return changed(now, id, (tab, turn) => {
    if (tab.site === null) return tab;
    const site = change(tab.site, turn);
    return site === tab.site ? tab : { ...tab, site };
  });
}

/** With each site that `is` one to open again asked for anew, where it was. */
function reopened(now: I2pLive, is: (site: I2pLiveSite) => boolean): I2pLive {
  return now.tabs.reduce(
    (live, { id }) =>
      changedSite(live, id, (site, turn) =>
        is(site) ? asked({ ...site, opened: null }, turn) : site,
      ),
    now,
  );
}

function seenIn(now: I2pLive, look: I2pLook): I2pLive {
  return reopened({ ...now, look }, () => true);
}

/** With one more tab, which is active: on `to`, or on the address book. */
function added(now: I2pLive, to: I2pSitePlace | null): I2pLive {
  const id = now.ids + 1;
  const taken = new Set(now.tabs.map(({ slot }) => slot));
  let slot = 0;
  while (taken.has(slot)) slot += 1;
  const tab: I2pTab = {
    id,
    slot,
    entries: [to === null ? { kind: "BOOK" } : siteEntry(to)],
    index: 0,
    site: null,
  };
  return changed(
    { ...now, tabs: [...now.tabs, tab], active: id, ids: id },
    id,
    (tab, turn) => (to === null ? tab : opening(tab, turn)),
  );
}

/** Without the tab of `id`. The last leaves one on the address book. */
function closed(now: I2pLive, id: number): I2pLive {
  const at = now.tabs.findIndex((tab) => tab.id === id);
  if (at === -1) return now;
  const tabs = now.tabs.filter((tab) => tab.id !== id);
  const beside = tabs[at] ?? tabs[at - 1];
  if (beside === undefined) return added({ ...now, tabs }, null);
  return { ...now, tabs, active: now.active === id ? beside.id : now.active };
}

function siteEntry({ host, path }: I2pSitePlace): I2pEntry {
  return { kind: "SITE", host, path };
}

/** `tab` with the site of the entry it is on newly opened, if that is one. */
function opening(tab: I2pTab, turn: number): I2pTab {
  const entry = tab.entries[tab.index];
  if (entry?.kind !== "SITE") return { ...tab, site: null };
  const { host, path } = entry;
  return {
    ...tab,
    site: {
      host,
      turn,
      going: {
        kind: "ENTRY",
        index: tab.index,
        path,
        starts: true,
        waits: false,
      },
      arrived: false,
      returned: null,
      opened: null,
      error: null,
      from: path,
      loaded: false,
      loading: true,
      loads: 0,
      unread: false,
      told: 0,
      counted: 0,
      holds: 0,
      icon: null,
      iconFailed: null,
    },
  };
}

/** `site`, with the daemon asked to open it again. */
function asked(site: I2pLiveSite, turn: number): I2pLiveSite {
  const { opened, loaded } = site;
  return {
    ...sentOn(site),
    turn,
    error: null,
    loaded: loaded && opened !== null,
    loading: true,
  };
}

/** `site` with its frame waiting for nothing before it is sent. */
function sentOn(site: I2pLiveSite): I2pLiveSite {
  const { going } = site;
  return going?.kind === "ENTRY" && going.waits
    ? { ...site, going: { ...going, waits: false } }
    : site;
}

function i2pSiteWaits({ going }: I2pLiveSite): boolean {
  return going?.kind === "ENTRY" && going.waits;
}

/** Whether a move of `tab` waits for the daemon. None other starts then. */
function i2pTabWaits({ site }: I2pTab): boolean {
  return site !== null && i2pSiteWaits(site);
}

/** The entry that `tab` is on, or is on its way to. */
function heading({ site, index }: I2pTab): number {
  return site?.going?.kind === "ENTRY" ? site.going.index : index;
}

function sent(site: I2pLiveSite, going: I2pGoing): I2pLiveSite {
  return { ...site, going, returned: null, loading: true, unread: false };
}

/**
 * `tab` on its way to the entry at `index`, if there is one: to the page as it
 * was `kept`, if it was, or to the site's own.
 */
function stepped(
  tab: I2pTab,
  index: number,
  turn: number,
  kept: boolean,
): I2pTab {
  const { site } = tab;
  const entry = tab.entries[index];
  if (entry === undefined) return tab;
  if (entry.kind === "BOOK" || site?.host !== entry.host) {
    return opening({ ...tab, index }, turn);
  }
  const { path } = entry;
  return {
    ...tab,
    site: sent(site, {
      kind: "ENTRY",
      index,
      path,
      starts: false,
      waits: kept && site.opened !== null,
    }),
  };
}

/** `tab` on its way to an address. */
function gone(tab: I2pTab, to: I2pSitePlace, turn: number): I2pTab {
  const { site } = tab;
  if (site?.host !== to.host) {
    return opening({ ...tab, ...pushed(tab, to) }, turn);
  }
  const { path } = to;
  return path === i2pTabPlace(tab)?.path
    ? stepped(tab, tab.index, turn, false)
    : { ...tab, site: sent(site, { kind: "ADDRESS", path, starts: false }) };
}

/**
 * Back to the page `tab` was on. If that is what led off the site, or none of
 * it was in yet, to its front page, and no further.
 */
function returned(tab: I2pTab): I2pTab {
  const { site } = tab;
  const on = i2pTabPlace(tab);
  if (site === null || site.opened === null || on === null) return tab;
  if (site.returned === "/") {
    return { ...tab, site: { ...site, going: null, loading: false } };
  }
  const path = site.returned === null && site.arrived ? on.path : "/";
  return {
    ...tab,
    ...(site.arrived ? {} : entered(tab, tab.index, { host: on.host, path })),
    site: {
      ...site,
      going: { kind: "RETURN", path, starts: false },
      returned: path,
      loading: false,
      unread: false,
    },
  };
}

/**
 * The same pass leaves the frame as it is, and so does no answer. Another is
 * another frame, on the page this one was on.
 */
function answered(
  tab: I2pTab,
  answer:
    { ok: true; opened: I2pSiteOpened } | { ok: false; error: FailedRequest },
): I2pTab {
  const { site, index } = tab;
  const on = i2pTabPlace(tab);
  if (site === null || on === null) return tab;
  if (!answer.ok) {
    return {
      ...tab,
      site: {
        ...site,
        error: answer.error,
        loading: site.opened !== null && site.loading,
      },
    };
  }
  const { opened } = answer;
  if (site.opened?.pass === opened.pass) {
    return { ...tab, site: { ...site, error: null } };
  }
  const going: I2pGoing = {
    ...(sentOn(site).going ?? {
      kind: "ENTRY",
      index,
      path: on.path,
      waits: false,
    }),
    starts: true,
  };
  return {
    ...tab,
    site: {
      ...site,
      opened,
      error: null,
      going,
      from: going.path,
      loaded: false,
      loading: true,
      unread: false,
      told: 0,
      counted: 0,
    },
  };
}

/**
 * `tab` with its frame on `page`. A page the frame went to by itself is the
 * next entry of the history; one that Weaver sent it to is where it was sent,
 * unless the site sent it on.
 */
function reported(
  tab: I2pTab,
  site: I2pLiveSite,
  {
    page,
    icon,
    transitions,
  }: {
    page: string | null;
    icon: string | null;
    transitions: number | null;
  },
): I2pTab {
  const { host, going } = site;
  const before = i2pTabPlace(tab)?.path;
  const there = {
    ...tab,
    site: {
      ...site,
      going: null,
      unread: false,
      arrived: site.arrived || page !== null,
      returned: page === null ? site.returned : null,
      icon: page === null ? site.icon : icon,
      counted: transitions ?? site.counted,
      loading:
        site.loading || (transitions !== null && site.told > transitions),
    },
  };
  switch (going?.kind) {
    case "ENTRY": {
      const path = page === null || page === before ? going.path : page;
      return { ...there, ...entered(tab, going.index, { host, path }) };
    }
    case "ADDRESS": {
      // One that no page came of stays the entry, to be tried again.
      const path = page === null || page === before ? going.path : page;
      return { ...there, ...pushed(tab, { host, path }) };
    }
    case "RETURN":
    case undefined:
      if (page === null) return there;
      return {
        ...there,
        ...(site.returned === null
          ? pushed(tab, { host, path: page })
          : entered(tab, tab.index, { host, path: page })),
      };
  }
}

type Pages = Pick<I2pTab, "entries" | "index">;

/** On the entry at `index`, which is `to`. */
function entered({ entries }: Pages, index: number, to: I2pSitePlace): Pages {
  return {
    entries: entries.map((entry, at) => (at === index ? siteEntry(to) : entry)),
    index,
  };
}

/** On `to`, after the entry that `tab` is on and before none. */
function pushed(tab: Pages, to: I2pSitePlace): Pages {
  const on = tab.entries[tab.index];
  if (on?.kind === "SITE" && on.host === to.host && on.path === to.path) {
    return { entries: tab.entries, index: tab.index };
  }
  const entries = [...tab.entries.slice(0, tab.index + 1), siteEntry(to)].slice(
    -I2P_PAGES_MAX,
  );
  return { entries, index: entries.length - 1 };
}

export function i2pActiveTab({ tabs, active }: I2pLive): I2pTab | null {
  return tabs.find(({ id }) => id === active) ?? null;
}

/** The page that `tab` is on, or is to open at; null on the address book. */
export function i2pTabPlace(tab: I2pTab | null): I2pSitePlace | null {
  const entry = tab?.entries[tab.index];
  switch (entry?.kind) {
    case "SITE":
      return entry;
    case "BOOK":
    case undefined:
      return null;
  }
}

/** What the address of `tab` shows: where it is going, or is. */
export function i2pTabAddress(tab: I2pTab): string {
  const on = i2pTabPlace(tab);
  return on === null ? "" : on.host + (tab.site?.going?.path ?? on.path);
}

/**
 * Whether there is an entry to go back to, and one to go forward to. Neither
 * while a move waits.
 */
export function i2pTabMoves(tab: I2pTab): { back: boolean; forward: boolean } {
  const index = heading(tab);
  const waits = i2pTabWaits(tab);
  return {
    back: !waits && index > 0,
    forward: !waits && index + 1 < tab.entries.length,
  };
}

/** The page that the daemon is asked to show as it kept it, before `site` moves. */
export function i2pRevisits({ going, opened }: I2pLiveSite): string | null {
  return going?.kind === "ENTRY" && going.waits && opened !== null
    ? going.path
    : null;
}

/**
 * The address of the icon of `tab`: the one its page names, or where a site
 * has one. Null for the address book, before a page is in, and where it could
 * not be shown: another stands for it.
 */
export function i2pTabIcon(tab: I2pTab, baseUri: string): string | null {
  const { site } = tab;
  if (site === null || site.opened === null || !site.arrived) return null;
  const { opened, icon, iconFailed } = site;
  const address = i2pSiteFrameUrl(
    baseUri,
    opened.pass,
    opened.host,
    icon ?? "/favicon.ico",
  );
  return address === iconFailed ? null : address;
}

/** Weaver's own address of the browser on `to`. */
export function i2pBrowsingRoute(to: I2pSitePlace | null): string {
  return to === null ? "/i2p-browsing" : i2pSiteRoute(to.host, to.path);
}

/** Where the navigation leads: the active tab. */
export function i2pBrowsingTo(live: I2pLive): string {
  return i2pBrowsingRoute(i2pTabPlace(i2pActiveTab(live)));
}
