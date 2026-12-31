// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import {
  i2pSiteFrameUrl,
  i2pSiteRoute,
  needsI2pScriptsChoice,
  type I2pScriptsChoice,
  type I2pSiteFailure,
} from "../../lib/i2p.ts";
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
  /**
   * Off a page of Weaver's own, which is none of the site's, to the page it
   * was on: as the daemon kept it, so `waits` as an entry's does.
   */
  | { kind: "RETURN"; waits: boolean }
);

/** Whether the daemon is still to be asked for the page it kept, before the frame is sent. */
function waitsOn(going: I2pGoing | null): boolean {
  switch (going?.kind) {
    case "ENTRY":
    case "RETURN":
      return going.waits;
    case "ADDRESS":
    case undefined:
      return false;
  }
}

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
  /** Why the page it went to has nothing to show; null while it has. */
  failed: {
    reason: I2pSiteFailure;
    /** The page that told so is in. The next is another. */
    loaded: boolean;
  } | null;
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
  /** What the history of its tab was before it was opened. */
  before: I2pPages;
}

/** The site that a tab is to open once its scripts are chosen. */
export interface I2pAsking extends I2pSitePlace {
  /** Tells one asking of the daemon what was chosen from the next. */
  turn: number;
  /** The daemon is being asked, or has nothing and the operator is. */
  choice: "READING" | "NOT_CHOSEN";
  /** What the history of its tab is once the site is opened. */
  pages: I2pPages;
}

export interface I2pPages {
  /** Where a tab was, the oldest first. */
  entries: readonly I2pEntry[];
  /** Which of them it is on. */
  index: number;
}

export interface I2pTab extends I2pPages {
  id: number;
  /** Which of the session's frames it is to the daemon. */
  slot: number;
  /** The site of the entry it is on; null on the address book. */
  site: I2pLiveSite | null;
  /** The site it waits to open. It is on none meanwhile. */
  asking: I2pAsking | null;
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
  /** How many times the daemon was asked of a site, or to open one. */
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
  /**
   * The scripts of `host` were set: open it under other passes, in each tab
   * that is on it or waits to be.
   */
  | { kind: "REOPEN"; host: string }
  /**
   * Open every site under other passes, in other colours. One whose page
   * failed is tried again.
   */
  | { kind: "COLORS"; colors: I2pSiteColors }
  | { kind: "SCHEME"; scheme: I2pColorScheme }
  /** The operator's moves in the active tab. */
  | { kind: "BACK" }
  | { kind: "FORWARD" }
  | { kind: "RELOAD" }
  | ({ kind: "GO"; tab: number } & I2pSitePlace)
  /** The daemon's answer to the asking of `turn`. Null if there was none. */
  | { kind: "CHOICE"; turn: number; choice: I2pScriptsChoice | null }
  /** The operator chose nothing for the site that `tab` waits to open. */
  | { kind: "CANCEL"; tab: number }
  /** Its frame shows a page of Weaver's own, which leads nowhere. */
  | { kind: "RETURN"; tab: number }
  /** And that page told that a torrent may be held for it. */
  | { kind: "HELD"; tab: number }
  /** Its frame shows one that told why the site's page does not. */
  | { kind: "FAILED"; tab: number; reason: I2pSiteFailure }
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
  /** The page it set out for under `pass` began to arrive. */
  | { kind: "ARRIVED"; tab: number; pass: string }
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
      return now.tabs.reduce(
        (live, { id }) =>
          changed(live, id, (tab, turn) => {
            const { site, asking } = tab;
            if (asking?.host === change.host) return begun(tab, asking, turn);
            return site?.host === change.host
              ? { ...tab, site: reopened(site, turn) }
              : tab;
          }),
        now,
      );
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
        if (tab.asking !== null) return tab;
        const { site } = stepped(tab, tab.index, turn, false);
        return site === null ? tab : { ...tab, site: asked(site, turn) };
      });
    case "GO":
      return changed(now, change.tab, (tab, turn) => gone(tab, change, turn));
    case "CHOICE": {
      const tab = now.tabs.find(({ asking }) => asking?.turn === change.turn);
      return changed(now, tab?.id ?? null, (tab, turn) => {
        const { asking } = tab;
        if (asking === null) return tab;
        switch (change.choice) {
          case "NOT_CHOSEN":
            return { ...tab, asking: { ...asking, choice: "NOT_CHOSEN" } };
          case "ON":
          case "OFF":
          // The daemon opens none that nothing is chosen for, and says so.
          case null:
            return begun(tab, asking, turn);
        }
      });
    }
    case "CANCEL":
      return changed(now, change.tab, (tab) =>
        tab.asking === null
          ? tab
          : { ...tab, ...followed(tab, { kind: "BOOK" }), asking: null },
      );
    case "RETURN":
      return changed(now, change.tab, returned);
    case "HELD":
      return changedSite(
        changed(now, change.tab, returned),
        change.tab,
        (site) => ({ ...site, loading: false, holds: site.holds + 1 }),
      );
    case "FAILED":
      return changedSite(now, change.tab, (site) =>
        // What came in while a move waits is not what it leads to.
        i2pSiteWaits(site)
          ? site
          : {
              ...site,
              failed: { reason: change.reason, loaded: false },
              loading: false,
            },
      );
    case "ANSWERED": {
      const tab = now.tabs.find(({ site }) => site?.turn === change.turn);
      return changed(now, tab?.id ?? null, (tab, turn) =>
        answered(tab, change.answer, turn),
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
    case "ARRIVED":
      // It is on that page from here, whenever the rest of it comes in.
      return changedSite(now, change.tab, (site) =>
        site.opened?.pass === change.pass && !i2pSiteWaits(site)
          ? { ...site, loads: site.loads + 1, unread: true }
          : site,
      );
    case "REVISITED":
      return changedSite(now, change.tab, sentOn);
    case "LOADED":
      return changedSite(now, change.tab, (site) =>
        site.opened?.pass === change.pass
          ? {
              ...site,
              loaded: site.loaded || !i2pSiteWaits(site),
              failed:
                site.failed === null || site.failed.loaded
                  ? null
                  : { ...site.failed, loaded: true },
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
    turns:
      next.site?.turn === turn || next.asking?.turn === turn ? turn : now.turns,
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

/** `site` to be opened under another pass, where it was. */
function reopened(site: I2pLiveSite, turn: number): I2pLiveSite {
  return asked({ ...site, opened: null }, turn);
}

/** With every site opened again in `look`. One that is asked about waits on. */
function seenIn(now: I2pLive, look: I2pLook): I2pLive {
  return now.tabs.reduce<I2pLive>(
    (live, { id }) => changedSite(live, id, reopened),
    { ...now, look },
  );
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
    entries: [{ kind: "BOOK" }],
    index: 0,
    site: null,
    asking: null,
  };
  return changed(
    { ...now, tabs: [...now.tabs, tab], active: id, ids: id },
    id,
    (tab, turn) =>
      to === null
        ? tab
        : opening(tab, { entries: [siteEntry(to)], index: 0 }, turn),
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

/**
 * `tab` on its way to the entry `pages` is on. A site is not opened before the
 * daemon has what is chosen for its scripts, and is no entry until then.
 */
function opening(tab: I2pTab, pages: I2pPages, turn: number): I2pTab {
  const entry = pages.entries[pages.index];
  if (entry?.kind !== "SITE") {
    return { ...tab, ...pages, site: null, asking: null };
  }
  const { host, path } = entry;
  return {
    ...tab,
    site: null,
    asking: { host, path, turn, choice: "READING", pages },
  };
}

/** `tab` with the site it waited for newly opened. */
function begun(
  tab: I2pTab,
  { host, path, pages }: I2pAsking,
  turn: number,
): I2pTab {
  return {
    ...tab,
    ...pages,
    asking: null,
    site: {
      host,
      turn,
      going: {
        kind: "ENTRY",
        index: pages.index,
        path,
        starts: true,
        waits: false,
      },
      arrived: false,
      returned: null,
      opened: null,
      error: null,
      failed: null,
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
      before: { entries: tab.entries, index: tab.index },
    },
  };
}

/** `site`, with the daemon asked to open it again. */
function asked(site: I2pLiveSite, turn: number): I2pLiveSite {
  return {
    ...sentOn(site),
    turn,
    error: null,
    failed: null,
    loaded: site.opened !== null && i2pSiteShows(site),
    loading: true,
  };
}

/** `site` with its frame waiting for nothing before it is sent. */
function sentOn(site: I2pLiveSite): I2pLiveSite {
  const { going } = site;
  switch (going?.kind) {
    case "ENTRY":
    case "RETURN":
      return going.waits
        ? { ...site, going: { ...going, waits: false } }
        : site;
    case "ADDRESS":
    case undefined:
      return site;
  }
}

function i2pSiteWaits({ going }: I2pLiveSite): boolean {
  return waitsOn(going);
}

/** Whether `tab` or a move of it waits. None other starts then. */
function i2pTabWaits({ site, asking }: I2pTab): boolean {
  return asking !== null || (site !== null && i2pSiteWaits(site));
}

/** The entry that `tab` is on, or is on its way to. */
function heading({ site, index }: I2pTab): number {
  return site?.going?.kind === "ENTRY" ? site.going.index : index;
}

function sent(site: I2pLiveSite, going: I2pGoing): I2pLiveSite {
  return {
    ...site,
    going,
    returned: null,
    failed: null,
    loaded: i2pSiteShows(site),
    loading: true,
    unread: false,
  };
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
    return opening(tab, { entries: tab.entries, index }, turn);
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
    return opening(tab, pushed(tab, to), turn);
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
      going: { kind: "RETURN", path, starts: false, waits: true },
      returned: path,
      loading: false,
      unread: false,
    },
  };
}

/**
 * `tab` waiting for what is chosen for the scripts of `site`, which the daemon
 * did not open for want of it: to open where it was, or was going.
 */
function unchosen(tab: I2pTab, site: I2pLiveSite, turn: number): I2pTab {
  const { host, going, arrived, before } = site;
  const on = { entries: tab.entries, index: tab.index };
  const pages =
    going?.kind === "ENTRY"
      ? entered(tab, going.index, { host, path: going.path })
      : going?.kind === "ADDRESS"
        ? pushed(tab, { host, path: going.path })
        : on;
  const path = i2pTabPlace({ ...tab, ...pages })?.path ?? "/";
  return {
    ...tab,
    // Without a page of it in, it is none of where the tab was.
    ...(arrived ? on : before),
    site: null,
    asking: { host, path, turn, choice: "NOT_CHOSEN", pages },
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
  turn: number,
): I2pTab {
  const { site, index } = tab;
  const on = i2pTabPlace(tab);
  if (site === null || on === null) return tab;
  if (!answer.ok) {
    if (needsI2pScriptsChoice(answer.error)) return unchosen(tab, site, turn);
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
      failed: null,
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
      arrived: site.arrived || (page !== null && site.failed === null),
      returned: page === null ? site.returned : null,
      icon: page === null || site.failed !== null ? site.icon : icon,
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

/** On the entry at `index`, which is `to`. */
function entered(
  { entries }: I2pPages,
  index: number,
  to: I2pSitePlace,
): I2pPages {
  return {
    entries: entries.map((entry, at) => (at === index ? siteEntry(to) : entry)),
    index,
  };
}

/** On `to`, after the entry that `tab` is on and before none. */
function pushed(tab: I2pPages, to: I2pSitePlace): I2pPages {
  return followed(tab, siteEntry(to));
}

function followed({ entries, index }: I2pPages, by: I2pEntry): I2pPages {
  const on = entries[index];
  const there =
    by.kind === "BOOK"
      ? on?.kind === "BOOK"
      : on?.kind === "SITE" && on.host === by.host && on.path === by.path;
  if (there) return { entries, index };
  const next = [...entries.slice(0, index + 1), by].slice(-I2P_PAGES_MAX);
  return { entries: next, index: next.length - 1 };
}

export function i2pActiveTab({ tabs, active }: I2pLive): I2pTab | null {
  return tabs.find(({ id }) => id === active) ?? null;
}

/** The page that `tab` is on, or is to open at; null on the address book. */
export function i2pTabPlace(tab: I2pTab | null): I2pSitePlace | null {
  if (tab?.asking) return tab.asking;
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

/**
 * What the sites are seen in, as `tab` lets the operator change it. Null while
 * it asks about a site's scripts, and while no tab is on a site.
 */
export function i2pTabColors(
  { tabs, look }: I2pLive,
  tab: I2pTab,
): I2pSiteColors | null {
  return tab.asking === null && tabs.some(({ site }) => site !== null)
    ? look.colors
    : null;
}

/** Whether `tab` waits for a page, or for the daemon to say what is chosen. */
export function i2pTabLoads({ site, asking }: I2pTab): boolean {
  return site?.loading === true || asking?.choice === "READING";
}

/** Whether the frame of `site` has a page of it to show. */
export function i2pSiteShows({
  loaded,
  failed,
  arrived,
  returned,
}: I2pLiveSite): boolean {
  return loaded && failed === null && (arrived || returned === null);
}

/** Whether `tab` waits for a page of its site with none to show meanwhile. */
export function i2pTabStarts({ site }: I2pTab): boolean {
  return site !== null && site.loading && !site.loaded && site.failed === null;
}

/** The page that the daemon is asked to show as it kept it, before `site` moves. */
export function i2pRevisits({ going, opened }: I2pLiveSite): string | null {
  return going !== null && waitsOn(going) && opened !== null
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
