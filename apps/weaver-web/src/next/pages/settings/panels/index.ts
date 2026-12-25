// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { ComponentType } from "react";
import { isDeviceSession } from "@/lib/login-required";
import { onTv } from "../../../components/tv-frame";
import {
  availablePanels,
  PANEL_ENTRIES,
  type PanelEntry,
  type PanelsFor,
  type PanelSlug,
} from "../panel-list";
import { BackupPanel } from "./BackupPanel";
import { CategoriesPanel } from "./CategoriesPanel";
import { CrossSeedsPanel } from "./CrossSeedsPanel";
import { DevicesPanel } from "./DevicesPanel";
import { GeneralPanel } from "./GeneralPanel";
import { I2pPanel } from "./I2pPanel";
import {
  ScriptConfigurationPanel,
  ScriptListPanel,
} from "./PostProcessingPanel";
import { ProvidersPanel } from "./ProvidersPanel";
import { NetworkingPanel } from "./NetworkingPanel";
import { RssPanel } from "./RssPanel";
import { RulesPanel } from "./RulesPanel";
import { SchedulesPanel } from "./SchedulesPanel";
import { ScriptRunsPanel } from "./ScriptRunsPanel";
import { SecretsPanel } from "./SecretsPanel";
import { SecurityPanel } from "./SecurityPanel";
import { TorrentImportPanel } from "./TorrentImportPanel";
import { SharesPanel } from "./SharesPanel";
import { TorrentsPanel } from "./TorrentsPanel";
import { WatchFolderPanel } from "./WatchFolderPanel";
import { WebhookDeliveriesPanel } from "./WebhookDeliveriesPanel";
import { WebhooksPanel } from "./WebhooksPanel";

export {
  groupOf,
  isTorrentOnlyGroup,
  isTorrentOnlyPanel,
  PANEL_GROUPS,
  panelSearchTitle,
  settingsRail,
  type PanelGroup,
} from "../panel-list";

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

/** The panels there are, as `availablePanels` says. */
export function settingsPanels(server: PanelsFor): PanelDefinition[] {
  return availablePanels(SETTINGS_PANELS, server, onTv() && isDeviceSession());
}

export function findPanel(
  slug: string | undefined,
  panels: readonly PanelDefinition[] = SETTINGS_PANELS,
): PanelDefinition | undefined {
  return panels.find((panel) => panel.slug === slug);
}
