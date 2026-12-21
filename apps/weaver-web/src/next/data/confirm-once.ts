// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Confirmations someone can ask not to see again. Each has one id here; the
 * ids dismissed for good are kept by the server for the instance, loaded
 * once with the shell's start-up data and held in memory.
 */
export const CONFIRM_ONCE = {
  superSeeding: "torrent.super-seeding",
  /** The rights notice accepted when Usenet uploads were first turned on. */
  postingOptIn: "posting.opt-in",
} as const;

export type ConfirmOnceId = (typeof CONFIRM_ONCE)[keyof typeof CONFIRM_ONCE];

/**
 * The dismissed ids as the server said, or null before they have loaded or
 * when the load failed.
 */
export type DismissedConfirmations = readonly string[] | null;

/**
 * Whether a confirmation is skipped: only when the server is known to keep
 * it dismissed. Unknown asks.
 */
export function confirmOnceDismissed(
  held: DismissedConfirmations,
  id: ConfirmOnceId,
): boolean {
  return held?.includes(id) ?? false;
}

/** The held ids with `id` added, as a dismiss that is still being saved. */
export function withDismissed(
  held: DismissedConfirmations,
  id: ConfirmOnceId,
): string[] {
  const ids = held ?? [];
  return ids.includes(id) ? [...ids] : [...ids, id];
}

/** The held ids with `id` taken back, after its dismiss failed to save. */
export function withoutDismissed(
  held: DismissedConfirmations,
  id: ConfirmOnceId,
): DismissedConfirmations {
  return held === null ? null : held.filter((kept) => kept !== id);
}

let held: DismissedConfirmations = null;

/** The ids now held. */
export const heldDismissedConfirmations = (): DismissedConfirmations => held;

/** Holds what the server said; a missing answer leaves them unknown. */
export function noteDismissedConfirmations(
  ids: readonly string[] | null | undefined,
): void {
  held = ids ? [...ids] : held;
}

/** Replaces the held ids, as an update made here. */
export function holdDismissedConfirmations(ids: DismissedConfirmations): void {
  held = ids === null ? null : [...ids];
}
