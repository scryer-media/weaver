// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { sitePattern } from "./address.ts";
import { api } from "./api.ts";
import type { SendItem } from "./send.ts";

/** The sites a batch is fetched from. A magnet needs none. */
export function sitesOf(items: readonly SendItem[]): string[] {
  const sites = items.map(({ url }) => sitePattern(url));
  return [...new Set(sites.filter((site) => site !== null))];
}

/**
 * Ask the browser to allow `origins`. Call it straight from a click: null is
 * that the browser would not ask here.
 */
export async function requestSites(origins: string[]): Promise<boolean | null> {
  if (origins.length === 0) return true;
  try {
    return await api.permissions.request({ origins });
  } catch {
    return null;
  }
}
