// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// testids:begin
/** What only the TV app's screens draw. */
export const tvIds = {
  speedLimit: "tv-speed-limit",
  /** The way to link a device from an empty queue. */
  emptyLink: "tv-empty-link",
  /** Lets other devices in, where a code would otherwise show. */
  allowDevices: "tv-allow-devices",
  newCode: "tv-new-code",
  linkedDevices: "tv-linked-devices",
  figures: "tv-figures",
  back: "tv-back",
  swarm: "tv-swarm",
  /** One tracker of the open torrent, by its place in the list. */
  tracker: (index: number) => `tv-tracker-${index}`,
  peer: (index: number) => `tv-peer-${index}`,
  /** One file of the open job, by its place in the list. */
  file: (index: number) => `tv-file-${index}`,
  /** The scrolling part of a job's page. */
  page: "tv-page",
  state: "tv-state",
  /** Why a torrent is in its state. */
  reason: "tv-reason",
  /** What one tracker said last, by its place in the list. */
  trackerMessage: (index: number) => `tv-tracker-message-${index}`,
  lead: "tv-lead",
  location: "tv-location",
  action: (id: string) => `tv-action-${id}`,
  reannounce: "tv-reannounce",
  /** Settings' first row: the way in from another device's browser. */
  browserSetup: "tv-browser-setup",
  /** One row of Settings' list, by the address of the panel it opens after `/settings/`. */
  settingsRow: (slug: string) => `tv-settings-${slug}`,
  /** The tabs of a group of settings pages, each keyed by its page's address. */
  settingsPages: "tv-settings-pages",
  /** The frame of a group of settings pages that takes the whole screen. */
  wholeScreen: "tv-whole-screen",
} as const;
// testids:end
