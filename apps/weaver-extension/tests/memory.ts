// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { sitePattern } from "../src/address.ts";
import { MARK_ID, type Scripting, type Tabs } from "../src/marking.ts";
import { Store, type LocalItems, type SessionItems } from "../src/store.ts";

type Changes = Record<string, { oldValue?: unknown; newValue?: unknown }>;

/** Storage in memory, with every write to it in order. */
export function area(changed: (changes: Changes) => void = () => {}) {
  const held = new Map<string, unknown>();
  const writes: Record<string, unknown>[] = [];
  return {
    writes,
    get: async (key: string) => (held.has(key) ? { [key]: held.get(key) } : {}),
    set: async (items: Record<string, unknown>) => {
      writes.push(items);
      const changes: Changes = {};
      for (const [key, value] of Object.entries(items)) {
        changes[key] = { oldValue: held.get(key), newValue: value };
        held.set(key, value);
      }
      changed(changes);
    },
    remove: async (keys: string[]) => {
      const changes: Changes = {};
      for (const key of keys) {
        if (held.has(key)) changes[key] = { oldValue: held.get(key) };
        held.delete(key);
      }
      changed(changes);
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

/** A browser that answers nothing of note, except where `known` says. */
export function browser(known: Record<string, unknown>): unknown {
  return new Proxy(() => {}, {
    get: (_, name) => {
      // Not a promise: awaiting it ends here.
      if (name === "then" || typeof name === "symbol") return undefined;
      return known[name] ?? browser({});
    },
    apply: () => Promise.resolve(undefined),
  });
}

export type Heard = (
  message: { name: string; ask: unknown },
  sender: { url?: string; tab?: { id: number }; frameId?: number },
  respond: (answer: unknown) => void,
) => boolean;

/**
 * Registered scripts as a browser keeps them, and tabs by their address. The
 * page's script runs as it is written, one tab at a time, with `document` and
 * the browser's word of who asks being that tab's.
 */
export function pages(open: Record<number, string> = {}) {
  type Script = chrome.scripting.RegisteredContentScript;
  const held = new Map<string, Script>();
  const asked: ("register" | "unregister")[] = [];
  const ran: { tabId: number; what: "mark" | "unmark" }[] = [];
  const marks = new Map<number, string>();
  let hears: Heard | null = null;
  let current = 0;
  let answered: Promise<unknown> = Promise.resolve();
  let running: Promise<unknown> = Promise.resolve();

  const enter = (tabId: number) => {
    current = tabId;
    const documentElement = {
      setAttribute: (name: string, value: string) => {
        if (name === "data-weaver-extension") marks.set(tabId, value);
      },
      removeAttribute: (name: string) => {
        if (name === "data-weaver-extension") marks.delete(tabId);
      },
    };
    Object.assign(globalThis, { document: { documentElement } });
  };
  const sendMessage = (message: { name: string; ask: unknown }) => {
    const sender = { url: open[current], tab: { id: current }, frameId: 0 };
    const answer = new Promise<unknown>((respond, refuse) => {
      if (!hears?.(message, sender, respond)) refuse(new Error("unheard"));
    });
    answered = answer.catch(() => undefined);
    return answer;
  };

  const scripting: Scripting = {
    getRegisteredContentScripts: async ({ ids }) =>
      [...held.values()].filter(({ id }) => ids.includes(id)),
    registerContentScripts: async (scripts) => {
      for (const script of scripts) {
        if (held.has(script.id)) throw new Error("registered already");
        asked.push("register");
        held.set(script.id, script);
      }
    },
    unregisterContentScripts: async ({ ids }) => {
      for (const id of ids) {
        if (!held.delete(id)) throw new Error("not registered");
        asked.push("unregister");
      }
    },
    executeScript: (injection) => {
      const { tabId } = injection.target;
      const turn = ran.push({
        tabId,
        what: "func" in injection ? "unmark" : "mark",
      });
      const run = running.then(async () => {
        enter(tabId);
        if ("func" in injection) return injection.func();
        // Another query, so that the script runs anew.
        await import(`../src/mark-page.ts?${turn}`);
        await answered;
        // The script goes on from the same answer.
        await new Promise((next) => setImmediate(next));
      });
      running = run;
      return run;
    },
  };
  const tabs: Tabs = {
    query: async ({ url }) =>
      Object.entries(open)
        .filter(([, address]) => sitePattern(address) === url)
        .map(([id]) => ({ id: Number(id) })),
  };
  return {
    asked,
    ran,
    scripting,
    tabs,
    sendMessage,
    listen: (heard: Heard) => void (hears = heard),
    /** Every script begun has ended. */
    settled: () => running,
    /** The mark of each tab that has one. */
    marks: () => Object.fromEntries(marks),
    /** The sites registered, or null when nothing is. */
    marked: () => held.get(MARK_ID)?.matches ?? null,
    script: () => held.get(MARK_ID),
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
