// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { androidApp } from "../../../lib/android-bridge.ts";
import { isDeviceSession } from "../../../lib/login-required.ts";
import type { IconName } from "../../components/icons";
import type { PanelListItem } from "../../shell/rail-blocks";

/**
 * The settings panels, in rail order, apart from what each draws: the rail,
 * the More list, the search and a direct visit all go by this list.
 *
 * Former slugs redirect to where their settings live now (see
 * `SETTINGS_MOVED`), so existing bookmarks keep working.
 */

export type PanelGroup = "networking" | "torrents" | "scripts" | "webhooks";

/** The rail row each group of panels nests under: its name and its one icon. */
export const PANEL_GROUPS: Record<
  PanelGroup,
  {
    label: string;
    icon: IconName;
    /** The TV app gives the group's pages the whole screen, with no rail and no list of panels. */
    tvWholeScreen?: true;
  }
> = {
  networking: {
    label: "settings.networking",
    icon: "networking",
    tvWholeScreen: true,
  },
  torrents: { label: "next.settings.panel.torrents", icon: "downloads" },
  scripts: { label: "next.settings.panel.scripts", icon: "postProcessing" },
  webhooks: { label: "next.webhooks.title", icon: "webhooks" },
};

/** `"count:providers"` resolves to the server count; the others are chips. */
export type PanelTag = "alpha" | "beta" | "count:providers";

export interface PanelEntry {
  slug: string;
  /** The rail row the panel nests under, with the others that share it. */
  group?: PanelGroup;
  /** Translation key of the panel's name. */
  label: string;
  /** Right-hand rail tag. */
  tag?: PanelTag;
  /** The rail icon, from `ICONS`. */
  icon: IconName;
  /** A torrents' panel: there only while the server has torrents. */
  torrentOnly?: true;
  /** There only while the server's build has cross-seeding, on or off. */
  crossSeedOnly?: true;
  /** There only while the server's build has RSS feeds. */
  rssOnly?: true;
  /** A screen of the TV app, which no other browser has. */
  tvOnly?: true;
  /** The TV app leaves the panel out: it works on files chosen in the browser. */
  notOnTv?: true;
  /** The TV app opens the panel over the whole screen. */
  tvWholeScreen?: true;
}

/** What the server has that some panels are there for. */
export interface PanelsFor {
  /** The server has torrents, turned on or not. */
  torrents: boolean;
  /** The server offers scripts. */
  scripts: boolean;
  /** The server's build has cross-seeding. */
  crossSeeds: boolean;
  /** The server's build has RSS feeds. */
  rssFeeds: boolean;
}

export const PANEL_ENTRIES = [
  {
    slug: "general",
    label: "next.settings.panel.general",
    icon: "general",
  },
  {
    slug: "servers",
    label: "next.settings.panel.servers",
    tag: "count:providers",
    icon: "providers",
  },
  {
    slug: "shares",
    label: "next.settings.panel.shares",
    icon: "shares",
    tvWholeScreen: true,
  },
  {
    slug: "security",
    label: "next.settings.panel.security",
    icon: "security",
  },
  {
    slug: "secrets",
    label: "next.settings.panel.secrets",
    icon: "secrets",
  },
  {
    slug: "rss",
    label: "next.settings.panel.rss",
    icon: "rss",
    rssOnly: true,
  },
  {
    slug: "categories",
    label: "next.settings.panel.categories",
    icon: "categories",
  },
  {
    slug: "torrents/general",
    group: "torrents",
    label: "next.settings.panel.general",
    icon: "general",
    torrentOnly: true,
  },
  {
    slug: "torrents/i2p",
    group: "torrents",
    label: "next.settings.panel.i2p",
    icon: "proxies",
    torrentOnly: true,
  },
  {
    slug: "torrents/cross-seeds",
    group: "torrents",
    label: "next.nav.crossSeeds",
    icon: "compare",
    torrentOnly: true,
    crossSeedOnly: true,
    tag: "alpha",
  },
  {
    slug: "torrents/import",
    group: "torrents",
    label: "next.torrentImport.title",
    icon: "restore",
    torrentOnly: true,
    notOnTv: true,
  },
  {
    slug: "networking/overview",
    group: "networking",
    label: "settings.networkOverview",
    icon: "networkOverview",
  },
  {
    slug: "networking/egress",
    group: "networking",
    label: "settings.networkEgress",
    icon: "egress",
  },
  {
    slug: "networking/proxies",
    group: "networking",
    label: "settings.proxies",
    icon: "proxies",
  },
  {
    slug: "networking/routes",
    group: "networking",
    label: "settings.networkRoutes",
    icon: "routes",
  },
  {
    slug: "networking/dns",
    group: "networking",
    label: "next.dns.title",
    icon: "dns",
  },
  {
    slug: "networking/speed",
    group: "networking",
    label: "next.networking.speed.title",
    icon: "speedTest",
  },
  {
    slug: "schedules",
    label: "next.settings.panel.schedules",
    icon: "schedules",
  },
  {
    slug: "rules",
    label: "next.settings.panel.rules",
    tag: "beta",
    icon: "rules",
  },
  {
    slug: "scripts/configuration",
    group: "scripts",
    label: "next.settings.panel.scriptsConfiguration",
    tag: "beta",
    icon: "scriptConfiguration",
  },
  {
    slug: "scripts/list",
    group: "scripts",
    label: "next.settings.panel.scriptJobs",
    tag: "beta",
    icon: "scriptList",
  },
  {
    slug: "scripts/runs",
    group: "scripts",
    label: "next.settings.panel.scriptRuns",
    tag: "beta",
    icon: "scriptRuns",
  },
  {
    slug: "webhooks/configuration",
    group: "webhooks",
    label: "next.settings.panel.scriptsConfiguration",
    tag: "beta",
    icon: "webhooks",
  },
  {
    slug: "webhooks/deliveries",
    group: "webhooks",
    label: "next.webhooks.deliveries",
    tag: "beta",
    icon: "scriptRuns",
  },
  {
    slug: "watch-folder",
    label: "next.settings.panel.watchFolder",
    icon: "watchFolder",
  },
  {
    slug: "backup",
    label: "next.settings.panel.backup",
    icon: "backup",
  },
  {
    slug: "devices",
    label: "next.settings.panel.devices",
    icon: "devices",
    tvOnly: true,
    tvWholeScreen: true,
  },
] as const satisfies readonly PanelEntry[];

export type PanelSlug = (typeof PANEL_ENTRIES)[number]["slug"];

/**
 * Settings addresses that have moved, under /settings, and where each lands
 * now. Proxies live in Networking, the former post-processing panel in
 * Scripts, the former Bandwidth page's ceiling and quota usage on the Egress
 * page, and the torrents' own settings in the Torrents group.
 */
export const SETTINGS_MOVED: readonly (readonly [string, PanelSlug])[] = [
  ["proxies", "networking/proxies"],
  ["bandwidth", "networking/egress"],
  ["networking", "networking/overview"],
  ["networking/bandwidth", "networking/egress"],
  ["post-processing", "scripts/configuration"],
  ["scripts", "scripts/configuration"],
  ["scripts/secrets", "secrets"],
  ["torrents", "torrents/general"],
  ["webhooks", "webhooks/configuration"],
];

/**
 * The panels there are: all but the torrents' own while the server lacks
 * torrents or has not said, all but the Scripts group's on a server that
 * offers no scripts, and all but Cross-seeds and RSS on one built without
 * them. The rail, the search and a direct visit all go by this list, so a
 * panel left out of it is, to each of them, a panel that does not exist. The
 * TV app's own are there only in it (`tv`).
 */
export function availablePanels<T extends PanelEntry>(
  panels: readonly T[],
  server: PanelsFor,
  tv = false,
): T[] {
  return panels.filter(
    (panel) =>
      (tv ? panel.notOnTv !== true : panel.tvOnly !== true) &&
      (server.torrents || panel.torrentOnly !== true) &&
      (server.scripts || panel.group !== "scripts") &&
      (server.crossSeeds || panel.crossSeedOnly !== true) &&
      (server.rssFeeds || panel.rssOnly !== true),
  );
}

/** The panels there are in this browser, as `availablePanels` says. */
export function panelsHere<T extends PanelEntry>(
  panels: readonly T[],
  server: PanelsFor,
): T[] {
  return availablePanels(
    panels,
    server,
    androidApp() === "tv" && isDeviceSession(),
  );
}

/** Whether `slug` is a panel there only while the server has torrents. */
export function isTorrentOnlyPanel(slug: string | undefined): boolean {
  return PANEL_ENTRIES.some(
    (panel: PanelEntry) => panel.slug === slug && panel.torrentOnly === true,
  );
}

/** Whether every panel of `group` is there only while the server has torrents. */
export function isTorrentOnlyGroup(group: PanelGroup): boolean {
  const members = PANEL_ENTRIES.filter(
    (panel: PanelEntry) => panel.group === group,
  );
  return (
    members.length > 0 &&
    members.every((panel: PanelEntry) => panel.torrentOnly === true)
  );
}

/** The group a settings address opens, from its first segment. */
export function groupOf(to: string): PanelGroup | null {
  const head = to.slice("/settings/".length).split("/")[0];
  return head !== undefined && head in PANEL_GROUPS
    ? (head as PanelGroup)
    : null;
}

/**
 * A panel's heading in the search results: its rail name, after its group's
 * when it nests under one, since "Proxies" alone does not say where it lives.
 */
export function panelSearchTitle(
  t: (key: string, params?: Record<string, string>) => string,
  entry: PanelEntry,
): string {
  const panel = t(entry.label);
  return entry.group
    ? t("next.settings.searchPanelPath", {
        group: t(PANEL_GROUPS[entry.group].label),
        panel,
      })
    : panel;
}

/** A panel's tag in words; null for one that says nothing now. */
function tagText(
  t: (key: string) => string,
  tag: PanelTag,
  providerCount: number,
): string | null {
  switch (tag) {
    case "alpha":
      return t("next.settings.alpha");
    case "beta":
      return t("next.settings.beta");
    case "count:providers":
      return providerCount > 0 ? String(providerCount) : null;
  }
}

/**
 * The rail's rows: every ungrouped panel at the top level, and each group as
 * one row there with its panels nested under it.
 */
export function settingsRail(
  t: (key: string) => string,
  providerCount: number,
  panels: readonly PanelEntry[],
): PanelListItem[] {
  const items: PanelListItem[] = [];
  const nested = new Map<PanelGroup, PanelListItem[]>();
  for (const entry of panels) {
    const row: PanelListItem = {
      to: `/settings/${entry.slug}`,
      label: t(entry.label),
      icon: entry.icon,
      tag:
        entry.tag === undefined
          ? undefined
          : (tagText(t, entry.tag, providerCount) ?? undefined),
    };
    if (!entry.group) {
      items.push(row);
      continue;
    }
    const siblings = nested.get(entry.group);
    if (siblings) {
      siblings.push(row);
      continue;
    }
    // The group's own row sits where its first panel would, and opens it.
    const children = [row];
    nested.set(entry.group, children);
    const group = PANEL_GROUPS[entry.group];
    items.push({
      to: row.to,
      label: t(group.label),
      icon: group.icon,
      children,
    });
  }
  // A tag every panel of a group carries is said once, on the group's row.
  return items.map((item) => {
    const shared = item.children?.[0]?.tag;
    if (
      shared === undefined ||
      !item.children?.every((child) => child.tag === shared)
    ) {
      return item;
    }
    return {
      ...item,
      tag: shared,
      children: item.children.map((child) => ({ ...child, tag: undefined })),
    };
  });
}
