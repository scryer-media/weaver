// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/**
 * Confirmations someone can ask not to see again. Each has one id here; the
 * ids someone has dismissed for good are kept for this browser.
 */
export const CONFIRM_ONCE = {
  superSeeding: "torrent.super-seeding",
} as const;

export type ConfirmOnceId = (typeof CONFIRM_ONCE)[keyof typeof CONFIRM_ONCE];

const CONFIRM_ONCE_STORAGE_KEY = "weaver.ui.confirm-once";

const browserStorage = () => window.localStorage;

function readIds(storage: () => Storage): string[] {
  try {
    const stored: unknown = JSON.parse(
      storage().getItem(CONFIRM_ONCE_STORAGE_KEY) ?? "[]",
    );
    return Array.isArray(stored)
      ? stored.filter((id): id is string => typeof id === "string")
      : [];
  } catch {
    // Blocked or unreadable storage: nothing was dismissed, so it asks.
    return [];
  }
}

/** Whether someone asked not to be shown this confirmation again. */
export function confirmOnceDismissed(
  id: ConfirmOnceId,
  storage: () => Storage = browserStorage,
): boolean {
  return readIds(storage).includes(id);
}

/** Keeps this confirmation from showing again in this browser. */
export function dismissConfirmOnce(
  id: ConfirmOnceId,
  storage: () => Storage = browserStorage,
): void {
  const ids = readIds(storage);
  if (ids.includes(id)) {
    return;
  }
  try {
    storage().setItem(CONFIRM_ONCE_STORAGE_KEY, JSON.stringify([...ids, id]));
  } catch {
    // Storage can be blocked; the confirmation then shows again next time.
  }
}
