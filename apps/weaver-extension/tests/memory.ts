// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { Store, type LocalItems, type SessionItems } from "../src/store.ts";

/** Storage in memory, with every write to it in order. */
export function area() {
  const held = new Map<string, unknown>();
  const writes: Record<string, unknown>[] = [];
  return {
    writes,
    get: async (key: string) => (held.has(key) ? { [key]: held.get(key) } : {}),
    set: async (items: Record<string, unknown>) => {
      writes.push(items);
      for (const [key, value] of Object.entries(items)) held.set(key, value);
    },
    remove: async (keys: string[]) => {
      for (const key of keys) held.delete(key);
    },
  };
}

export function memory() {
  const disk = area();
  return {
    local: new Store<LocalItems>(disk),
    session: new Store<SessionItems>(area()),
    writes: disk.writes,
  };
}

export const LINK = {
  base: "http://weaver.test:9090",
  tokenEndpoint: "http://weaver.test:9090/oauth/token",
  revocationEndpoint: "http://weaver.test:9090/oauth/revoke",
  clientId: "client",
  accessToken: "access-1",
  refreshToken: "refresh-1",
  expiresAt: 1_000_000,
};
