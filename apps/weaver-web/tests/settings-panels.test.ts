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
  WEBHOOK_ENTRIES,
  WEBHOOKS_WIRED,
  type PanelEntry,
} from "../src/next/pages/settings/panel-list.ts";
import { englishTranslate } from "./english-translate.ts";

const key = (name: string) => name;
const entry = (slug: string): PanelEntry => {
  const found = PANEL_ENTRIES.find((panel: PanelEntry) => panel.slug === slug);
  assert.ok(found, `${slug} is a panel`);
  return found;
};

test("with torrents, General and I2P are listed under one Torrents row", () => {
  const rail = settingsRail(key, 0, availablePanels(PANEL_ENTRIES, true));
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
  const panels = availablePanels(PANEL_ENTRIES, false);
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
  const rail = settingsRail(key, 0, [
    ...PANEL_ENTRIES.filter((panel: PanelEntry) => panel.group !== "webhooks"),
    ...WEBHOOK_ENTRIES,
  ]);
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
    WEBHOOK_ENTRIES.map((panel) => panel.tag),
    ["beta", "beta"],
  );
});

test("the webhooks panels are listed, right after Scripts, only once the server serves them", () => {
  const slugs = PANEL_ENTRIES.map((panel: PanelEntry) => panel.slug);
  const after = slugs.indexOf("scripts/runs") + 1;
  const webhooks = WEBHOOK_ENTRIES.map((panel) => panel.slug);
  assert.deepEqual(
    slugs.filter((slug) => slug.startsWith("webhooks/")),
    WEBHOOKS_WIRED ? webhooks : [],
  );
  if (WEBHOOKS_WIRED)
    assert.deepEqual(slugs.slice(after, after + webhooks.length), webhooks);
});
