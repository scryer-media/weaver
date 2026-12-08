// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** Whether posting is on, and the posting jobs there are, as the server says. */
export interface PostingPresence {
  /** The settings turn posting on. */
  enabled: boolean;
  /** There is a posting job, in any state. */
  jobs: boolean;
  /** A posting job is not paused or held. */
  running: boolean;
}

/**
 * Whether posting things show, as the interface knows it: "unknown" until the
 * server has said.
 *
 * Posting things (the Post screen, a server's posting switch and route) show
 * while posting is on, and also while any posting job is left, so turning
 * posting off never hides the jobs still there. Until the answer comes, or
 * while the read fails, they stay hidden: nothing shows and then goes, and a
 * failed read is never taken for off.
 */
export type PostingState = "on" | "off" | "unknown";

/** The state from the server's answer: none yet, or a failed read, is unknown. */
export function postingStateFrom(
  presence: PostingPresence | null | undefined,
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
  presence: PostingPresence | null | undefined,
): boolean {
  return presence?.enabled === true;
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
