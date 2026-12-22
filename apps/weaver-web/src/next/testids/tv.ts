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
  lead: "tv-lead",
  location: "tv-location",
  action: (id: string) => `tv-action-${id}`,
  reannounce: "tv-reannounce",
} as const;
// testids:end
