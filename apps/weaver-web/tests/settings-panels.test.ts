// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  availablePanels,
  groupOf,
  isTorrentOnlyGroup,
  isTorrentOnlyPanel,
  PANEL_ENTRIES,
  panelSearchTitle,
  SETTINGS_MOVED,
  settingsRail,
  type PanelEntry,
} from "../src/next/pages/settings/panel-list.ts";
import { englishTranslate } from "./english-translate.ts";

const key = (name: string) => name;
const entry = (slug: string): PanelEntry => {
  const found = PANEL_ENTRIES.find((panel: PanelEntry) => panel.slug === slug);
  assert.ok(found, `${slug} is a panel`);
  return found;
};

test("with torrents, General, I2P and Import are listed under one Torrents row", () => {
  const rail = settingsRail(
    key,
    0,
    availablePanels(PANEL_ENTRIES, {
      torrents: true,
      scripts: true,
      crossSeeds: true,
      rssFeeds: true,
    }),
  );
  const rows = rail.filter((row) => groupOf(row.to) === "torrents");
  assert.equal(rows.length, 1);
  assert.deepEqual(
    {
      to: rows[0].to,
      label: rows[0].label,
      icon: rows[0].icon,
      children: rows[0].children?.map(({ to, label }) => ({ to, label })),
    },
    {
      to: "/settings/torrents/general",
      label: "next.settings.panel.torrents",
      icon: "downloads",
      children: [
        {
          to: "/settings/torrents/general",
          label: "next.settings.panel.general",
        },
        { to: "/settings/torrents/i2p", label: "next.settings.panel.i2p" },
        {
          to: "/settings/torrents/cross-seeds",
          label: "next.nav.crossSeeds",
        },
        { to: "/settings/torrents/import", label: "next.torrentImport.title" },
      ],
    },
  );
  // The group sits where the single Torrents panel sat: after Categories.
  const order = rail.map((row) => row.to);
  assert.equal(
    order.indexOf("/settings/torrents/general"),
    order.indexOf("/settings/categories") + 1,
  );
});

test("without torrents, or before the server says, neither torrent panel is listed anywhere", () => {
  const panels = availablePanels(PANEL_ENTRIES, {
    torrents: false,
    scripts: true,
    crossSeeds: true,
    rssFeeds: true,
  });
  assert.deepEqual(
    panels.filter((panel) => panel.slug.startsWith("torrents/")),
    [],
  );
  const rail = settingsRail(key, 0, panels);
  const every = rail.flatMap((row) => [row, ...(row.children ?? [])]);
  assert.deepEqual(
    every.filter((row) => groupOf(row.to) === "torrents"),
    [],
  );
});

test("a direct visit to either torrent panel waits for the server as the Torrents panel did", () => {
  assert.equal(isTorrentOnlyPanel("torrents/general"), true);
  assert.equal(isTorrentOnlyPanel("torrents/i2p"), true);
  assert.equal(isTorrentOnlyPanel("torrents/cross-seeds"), true);
  assert.equal(isTorrentOnlyPanel("torrents/import"), true);
  assert.equal(isTorrentOnlyPanel("general"), false);
  assert.equal(isTorrentOnlyPanel("networking/proxies"), false);
  assert.equal(isTorrentOnlyPanel(undefined), false);
  assert.equal(isTorrentOnlyGroup("torrents"), true);
  assert.equal(isTorrentOnlyGroup("networking"), false);
  assert.equal(isTorrentOnlyGroup("scripts"), false);
});

test("the former Torrents address goes to Torrents › General", () => {
  assert.deepEqual(
    SETTINGS_MOVED.filter(([from]) => from === "torrents"),
    [["torrents", "torrents/general"]],
  );
  const slugs = new Set(PANEL_ENTRIES.map((panel: PanelEntry) => panel.slug));
  for (const [from, to] of SETTINGS_MOVED) {
    assert.equal(slugs.has(from), false, `${from} is no panel of its own`);
    assert.equal(slugs.has(to), true, `${to} is a panel`);
  }
});

test("the search heads the I2P page's matches with its group", () => {
  assert.equal(
    panelSearchTitle(englishTranslate, entry("torrents/i2p")),
    "Torrents / I2P",
  );
  assert.equal(
    panelSearchTitle(englishTranslate, entry("torrents/general")),
    "Torrents / General",
  );
  assert.equal(groupOf("/settings/torrents/i2p"), "torrents");
  assert.equal(groupOf("/settings/categories"), null);
});

test("Webhooks is a section of its own, tagged beta, with its list and its deliveries", () => {
  const rail = settingsRail(
    key,
    0,
    availablePanels(PANEL_ENTRIES, {
      torrents: false,
      scripts: true,
      crossSeeds: true,
      rssFeeds: true,
    }),
  );
  const rows = rail.filter((row) => groupOf(row.to) === "webhooks");
  assert.equal(rows.length, 1);
  assert.deepEqual(
    {
      to: rows[0].to,
      label: rows[0].label,
      icon: rows[0].icon,
      children: rows[0].children?.map(({ to, label }) => ({ to, label })),
    },
    {
      to: "/settings/webhooks/configuration",
      label: "next.webhooks.title",
      icon: "webhooks",
      children: [
        {
          to: "/settings/webhooks/configuration",
          label: "next.settings.panel.scriptsConfiguration",
        },
        {
          to: "/settings/webhooks/deliveries",
          label: "next.webhooks.deliveries",
        },
      ],
    },
  );
  assert.deepEqual(
    PANEL_ENTRIES.filter((panel: PanelEntry) => panel.group === "webhooks").map(
      (panel) => panel.tag,
    ),
    ["beta", "beta"],
  );
});

test("the webhooks panels are listed right after Scripts, and their section's address opens the list", () => {
  const slugs = PANEL_ENTRIES.map((panel: PanelEntry) => panel.slug);
  const after = slugs.indexOf("scripts/runs") + 1;
  assert.deepEqual(slugs.slice(after, after + 2), [
    "webhooks/configuration",
    "webhooks/deliveries",
  ]);
  assert.deepEqual(
    SETTINGS_MOVED.filter(([from]) => from === "webhooks"),
    [["webhooks", "webhooks/configuration"]],
  );
});

test("the TV app alone has Devices and apps, and has no import of chosen files", () => {
  const slugs = (tv: boolean) =>
    availablePanels(
      PANEL_ENTRIES,
      { torrents: true, scripts: true, crossSeeds: true, rssFeeds: true },
      tv,
    ).map((panel) => panel.slug);
  assert.equal(slugs(false).includes("devices"), false);
  assert.equal(slugs(true).includes("devices"), true);
  assert.deepEqual(
    slugs(true).filter((slug) => slug !== "devices"),
    slugs(false).filter((slug) => slug !== "torrents/import"),
  );
  assert.equal(slugs(false).includes("torrents/import"), true);
});

test("without scripts, the Scripts group is no row and none of its addresses is a panel", () => {
  const all = availablePanels(PANEL_ENTRIES, {
    torrents: true,
    scripts: true,
    crossSeeds: true,
    rssFeeds: true,
  });
  const panels = availablePanels(PANEL_ENTRIES, {
    torrents: true,
    scripts: false,
    crossSeeds: true,
    rssFeeds: true,
  });
  assert.deepEqual(
    all.filter((panel) => !panels.includes(panel)).map((panel) => panel.slug),
    ["scripts/configuration", "scripts/list", "scripts/runs"],
  );
  const rail = settingsRail(key, 0, panels);
  assert.equal(
    rail.some((row) => groupOf(row.to) === "scripts"),
    false,
  );
  // The former addresses land on a panel that is not there either.
  const slugs = new Set<string>(panels.map((panel) => panel.slug));
  for (const from of ["scripts", "post-processing"]) {
    const to = SETTINGS_MOVED.find(([moved]) => moved === from)?.[1];
    assert.ok(to);
    assert.equal(slugs.has(to), false);
  }
});

test("on a server built without cross-seeding, Cross-seeds alone is no panel", () => {
  const server = { torrents: true, scripts: true, rssFeeds: true };
  const all = availablePanels(PANEL_ENTRIES, { ...server, crossSeeds: true });
  const panels = availablePanels(PANEL_ENTRIES, {
    ...server,
    crossSeeds: false,
  });
  assert.deepEqual(
    all.filter((panel) => !panels.includes(panel)).map((panel) => panel.slug),
    ["torrents/cross-seeds"],
  );
});

test("Cross-seeds alone is tagged alpha, and says so in the rail", () => {
  const alpha = PANEL_ENTRIES.filter(
    (panel: PanelEntry) => panel.tag === "alpha",
  );
  assert.deepEqual(
    alpha.map((panel) => panel.slug),
    ["torrents/cross-seeds"],
  );
  const tags = settingsRail(englishTranslate, 2, PANEL_ENTRIES)
    .flatMap((row) => [row, ...(row.children ?? [])])
    .filter((row) => row.tag !== undefined);
  const tagOf = (to: string) => tags.find((row) => row.to === to)?.tag;
  assert.equal(tagOf("/settings/torrents/cross-seeds"), "Alpha");
  assert.equal(tagOf("/settings/rules"), "Beta");
  assert.equal(tagOf("/settings/servers"), "2");
});

test("on a server built without RSS feeds, RSS alone is no panel", () => {
  const server = { torrents: true, scripts: true, crossSeeds: true };
  const all = availablePanels(PANEL_ENTRIES, { ...server, rssFeeds: true });
  const panels = availablePanels(PANEL_ENTRIES, { ...server, rssFeeds: false });
  assert.deepEqual(
    all.filter((panel) => !panels.includes(panel)).map((panel) => panel.slug),
    ["rss"],
  );
});
