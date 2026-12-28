// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { lazy, type ComponentType } from "react";
import {
  PANEL_ENTRIES,
  panelsHere,
  type PanelEntry,
  type PanelsFor,
  type PanelSlug,
} from "../panel-list";
import { DevicesPanel } from "./DevicesPanel";
import { SharesPanel } from "./SharesPanel";

// Each panel loads the first time it is drawn. Devices and Shares come with
// the settings page: on a TV each is a whole screen that takes the remote's
// focus as it opens.
const BackupPanel = lazy(() =>
  import("./BackupPanel").then((m) => ({ default: m.BackupPanel })),
);
const CategoriesPanel = lazy(() =>
  import("./CategoriesPanel").then((m) => ({ default: m.CategoriesPanel })),
);
const CrossSeedsPanel = lazy(() =>
  import("./CrossSeedsPanel").then((m) => ({ default: m.CrossSeedsPanel })),
);
const GeneralPanel = lazy(() =>
  import("./GeneralPanel").then((m) => ({ default: m.GeneralPanel })),
);
const I2pPanel = lazy(() =>
  import("./I2pPanel").then((m) => ({ default: m.I2pPanel })),
);
const NetworkingPanel = lazy(() =>
  import("./NetworkingPanel").then((m) => ({ default: m.NetworkingPanel })),
);
const ProvidersPanel = lazy(() =>
  import("./ProvidersPanel").then((m) => ({ default: m.ProvidersPanel })),
);
const RssPanel = lazy(() =>
  import("./RssPanel").then((m) => ({ default: m.RssPanel })),
);
const RulesPanel = lazy(() =>
  import("./RulesPanel").then((m) => ({ default: m.RulesPanel })),
);
const SchedulesPanel = lazy(() =>
  import("./SchedulesPanel").then((m) => ({ default: m.SchedulesPanel })),
);
const ScriptConfigurationPanel = lazy(() =>
  import("./PostProcessingPanel").then((m) => ({
    default: m.ScriptConfigurationPanel,
  })),
);
const ScriptListPanel = lazy(() =>
  import("./PostProcessingPanel").then((m) => ({ default: m.ScriptListPanel })),
);
const ScriptRunsPanel = lazy(() =>
  import("./ScriptRunsPanel").then((m) => ({ default: m.ScriptRunsPanel })),
);
const SecretsPanel = lazy(() =>
  import("./SecretsPanel").then((m) => ({ default: m.SecretsPanel })),
);
const SecurityPanel = lazy(() =>
  import("./SecurityPanel").then((m) => ({ default: m.SecurityPanel })),
);
const TorrentImportPanel = lazy(() =>
  import("./TorrentImportPanel").then((m) => ({
    default: m.TorrentImportPanel,
  })),
);
const TorrentsPanel = lazy(() =>
  import("./TorrentsPanel").then((m) => ({ default: m.TorrentsPanel })),
);
const WatchFolderPanel = lazy(() =>
  import("./WatchFolderPanel").then((m) => ({ default: m.WatchFolderPanel })),
);
const WebhookDeliveriesPanel = lazy(() =>
  import("./WebhookDeliveriesPanel").then((m) => ({
    default: m.WebhookDeliveriesPanel,
  })),
);
const WebhooksPanel = lazy(() =>
  import("./WebhooksPanel").then((m) => ({ default: m.WebhooksPanel })),
);

/** What each panel draws. */
const PANEL_COMPONENTS: Record<PanelSlug, ComponentType> = {
  general: GeneralPanel,
  servers: ProvidersPanel,
  shares: SharesPanel,
  security: SecurityPanel,
  devices: DevicesPanel,
  rss: RssPanel,
  categories: CategoriesPanel,
  "torrents/general": TorrentsPanel,
  "torrents/i2p": I2pPanel,
  "torrents/cross-seeds": CrossSeedsPanel,
  "torrents/import": TorrentImportPanel,
  "networking/overview": NetworkingPanel,
  "networking/egress": NetworkingPanel,
  "networking/proxies": NetworkingPanel,
  "networking/routes": NetworkingPanel,
  "networking/dns": NetworkingPanel,
  "networking/speed": NetworkingPanel,
  schedules: SchedulesPanel,
  rules: RulesPanel,
  "scripts/configuration": ScriptConfigurationPanel,
  "scripts/secrets": SecretsPanel,
  "scripts/list": ScriptListPanel,
  "scripts/runs": ScriptRunsPanel,
  "webhooks/configuration": WebhooksPanel,
  "webhooks/deliveries": WebhookDeliveriesPanel,
  "watch-folder": WatchFolderPanel,
  backup: BackupPanel,
};

export interface PanelDefinition extends PanelEntry {
  Component: ComponentType;
}

/** The settings panels, in rail order, each with what it draws. */
export const SETTINGS_PANELS: readonly PanelDefinition[] = PANEL_ENTRIES.map(
  (entry) => ({ ...entry, Component: PANEL_COMPONENTS[entry.slug] }),
);

/** The panels there are, as `panelsHere` says. */
export function settingsPanels(server: PanelsFor): PanelDefinition[] {
  return panelsHere(SETTINGS_PANELS, server);
}

export function findPanel(
  slug: string | undefined,
  panels: readonly PanelDefinition[] = SETTINGS_PANELS,
): PanelDefinition | undefined {
  return panels.find((panel) => panel.slug === slug);
}
