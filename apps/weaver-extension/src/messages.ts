// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { api } from "./api.ts";
import type { SiteCalls } from "./catching.ts";
import type { LimitEdit } from "./limit.ts";
import type { PauseChange, QueueGlance } from "./operations.ts";
import type { Batch, Page, SendOptions } from "./send.ts";
import type { Answer } from "./weaver.ts";

/** What the pages ask of the background, which makes every call to Weaver. */
export interface Calls {
  /** The popup is open: the menu's categories are read again. */
  opened: { ask: null; answer: null };
  /** Bring the proxy in line; the state is read from storage. */
  refresh: { ask: { retryLogin: boolean }; answer: null };
  /** True when Weaver was told as well. */
  unlink: { ask: null; answer: boolean };
  newPassword: { ask: null; answer: Answer<null> };
  queue: { ask: null; answer: Answer<QueueGlance> };
  setLimit: { ask: LimitEdit; answer: Answer<null> };
  setPaused: { ask: PauseChange; answer: Answer<null> };
  categories: { ask: null; answer: string[] | null };
  /** Keep a batch while the browser asks to allow its sites. */
  hold: { ask: { batch: Batch }; answer: null };
  release: { ask: { allowed: boolean }; answer: null };
  sendAsked: {
    ask: { id: string; options: SendOptions; allowed: boolean };
    answer: null;
  };
  dropAsked: { ask: { id: string }; answer: null };
}

export type CallName = keyof Calls;

export type Handlers = {
  [K in CallName]: (ask: Calls[K]["ask"]) => Promise<Calls[K]["answer"]>;
};

/** Null is that the background failed at it. */
export function call<K extends CallName>(
  name: K,
  ask: Calls[K]["ask"],
): Promise<Calls[K]["answer"] | null> {
  return api.runtime.sendMessage({ name, ask });
}

export type SiteHandlers = {
  [K in keyof SiteCalls]: (
    ask: SiteCalls[K]["ask"],
    page: Page | null,
    /** The address asked from, as the browser says it. */
    from: string | null,
  ) => Promise<SiteCalls[K]["answer"]>;
};

type Sent<K> = { name: K; ask: never };

/**
 * Answer this extension's own pages, and its scripts in sites. The scripts
 * reach `site` only: a site could have broken into the process they run in.
 */
export function serve(site: SiteHandlers, handlers: Handlers): void {
  const own = api.runtime.getURL("");
  api.runtime.onMessage.addListener(
    (message: Sent<string>, sender, respond) => {
      const answer = sender.url?.startsWith(own)
        ? has(handlers, message) && handlers[message.name](message.ask)
        : has(site, message) &&
          site[message.name](message.ask, pageOf(sender), sender.url ?? null);
      if (answer === false) return false;
      answer.then(respond, () => respond(null));
      return true;
    },
  );
}

function pageOf({ tab, frameId }: chrome.runtime.MessageSender): Page | null {
  return tab?.id === undefined
    ? null
    : { tabId: tab.id, frameId: frameId ?? 0 };
}

function has<H extends object>(
  handlers: H,
  message: Sent<string>,
): message is Sent<keyof H & string> {
  return Object.hasOwn(handlers, message.name);
}
