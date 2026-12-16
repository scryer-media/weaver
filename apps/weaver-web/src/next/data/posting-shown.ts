// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { torrentAddsOffered, type TorrentPresence } from "./torrents-shown.ts";

/** Whether posting is on, and the upload jobs there are, as the server says. */
export interface UploadPresence {
  /** The server has uploads; the Android app's has none. */
  available: boolean;
  /** The settings turn posting on. */
  enabled: boolean;
  /** There is a usenet upload job, in any state. */
  jobs: boolean;
  /** A usenet upload job is not paused or held. */
  running: boolean;
  /** There is a torrent upload job, in any state. */
  torrentJobs: boolean;
  /** A torrent upload job is hashing or adding its seeding. */
  torrentRunning: boolean;
  /** Moves each time an upload job of either kind is made, changes state or goes. */
  revision: number;
}

/**
 * Whether posting things show, as the interface knows it: "unknown" until the
 * server has said.
 *
 * Posting things (the Upload screen, a server's posting switch and route) show
 * while posting is on, and also while any usenet upload job is left, so
 * turning posting off never hides the jobs still there. Torrent jobs are not
 * posting's: they alone show no posting thing. Until the answer comes, or
 * while the read fails, they stay hidden: nothing shows and then goes, and a
 * failed read is never taken for off.
 */
export type PostingState = "on" | "off" | "unknown";

/** The state from the server's answer: none yet, or a failed read, is unknown. */
export function postingStateFrom(
  presence: UploadPresence | null | undefined,
): PostingState {
  if (!presence) return "unknown";
  return presence.enabled || presence.jobs ? "on" : "off";
}

/** Whether posting things show: only once known to. */
export function postingShown(state: PostingState): boolean {
  return state === "on";
}

/**
 * Whether a screen offers to make a posting job: only while the switch is on,
 * as the server says. Jobs left while posting is off still show, but no new
 * one is offered, since the server refuses it.
 */
export function postingAddsOffered(
  presence: UploadPresence | null | undefined,
): boolean {
  return presence?.enabled === true;
}

/**
 * Whether the Upload section shows: while posting is on, while torrents are
 * on and the server has uploads (a torrent can be made), and while any upload
 * job of either kind is left. Unknown until the server has said both; a failed
 * read is never taken for off.
 */
export function uploadStateFrom(
  uploads: UploadPresence | null | undefined,
  torrents: TorrentPresence | null | undefined,
): PostingState {
  if (!uploads || !torrents) return "unknown";
  return uploads.enabled ||
    uploads.jobs ||
    uploads.torrentJobs ||
    (uploads.available && torrentAddsOffered(torrents))
    ? "on"
    : "off";
}

/**
 * Whether the server can post and make torrents, turned on or not: only once
 * known to. What shows even while posting is off, its settings panel, shows
 * by this.
 */
export function uploadsAvailable(
  presence: UploadPresence | null | undefined,
): boolean {
  return presence?.available === true;
}

/** What a posting-only screen draws: `on` while posting things show, `off` once known not to, `pending` until then. */
export function postingView<T>(
  state: PostingState,
  on: T,
  off: T,
  pending: T,
): T {
  return state === "on" ? on : state === "unknown" ? pending : off;
}
