// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { isPageOf, sitePattern } from "./address.ts";
import type { LinkTurn, LocalItems, Store } from "./store.ts";

/** The script that marks the linked Weaver's pages, and where it runs. */

export const MARK_ID = "mark-page";
export const MARK_FILE = "mark-page.js";

/** What it takes of the browser's `scripting`. */
export interface Scripting {
  getRegisteredContentScripts(filter: {
    ids: string[];
  }): Promise<{ matches?: string[] }[]>;
  registerContentScripts(
    scripts: chrome.scripting.RegisteredContentScript[],
  ): Promise<void>;
  unregisterContentScripts(filter: { ids: string[] }): Promise<void>;
  executeScript(
    injection: { target: { tabId: number } } & Injected,
  ): Promise<unknown>;
}

export type Injected = { files: string[] } | { func: () => void };

export interface Tabs {
  query(of: { url: string }): Promise<{ id?: number }[]>;
}

export interface MarkingParts {
  local: Store<LocalItems>;
  scripting: Scripting;
  tabs: Tabs;
  version: () => string;
}

/** What the script is told, which marks its page only when it is linked. */
export type MarkAnswer =
  { kind: "linked"; version: string } | { kind: "notLinked" };

/** Put into a page as it is written here, so it uses nothing from outside. */
export function unmarkPage(): void {
  document.documentElement.removeAttribute("data-weaver-extension");
}

export class Marking {
  readonly #parts: MarkingParts;
  #turn: Promise<void> = Promise.resolve();

  constructor(parts: MarkingParts) {
    this.#parts = parts;
  }

  /** Whether the page at `from` is the linked Weaver's. The browser says `from`. */
  async answer(from: string | null): Promise<MarkAnswer> {
    const { local, version } = this.#parts;
    const link = await local.get("link").catch(() => null);
    return link !== null && from !== null && isPageOf(link.base, from)
      ? { kind: "linked", version: version() }
      : { kind: "notLinked" };
  }

  /** Brings it in line with the link. The browser may have lost it, or kept it. */
  reconcile(): Promise<void> {
    return this.#next(async () => {
      await this.#register(null);
    });
  }

  /** `left` is where the Weaver was that the link was to before. */
  linkTurned(turn: LinkTurn, left: string | null): Promise<void> {
    switch (turn) {
      case "same":
        return Promise.resolve();
      case "ended":
        return this.#next(async () => {
          await this.#register(left);
        });
      case "made":
        return this.#next(async () => {
          const { site, cleared } = await this.#register(left);
          if (site !== null) await this.#markOpen(site, cleared);
        });
    }
  }

  /** One at a time, so that the link last held is what it ends on. */
  #next(work: () => Promise<void>): Promise<void> {
    // One that failed is made good by the next, at the latest at a start.
    this.#turn = this.#turn.then(work).catch(() => undefined);
    return this.#turn;
  }

  /**
   * Registered for the linked Weaver's site alone. The marks on any other's
   * go first, so that a background stopped halfway does it again.
   */
  async #register(left: string | null): Promise<{
    site: string | null;
    cleared: Map<number, Promise<unknown>>;
  }> {
    const { local, scripting } = this.#parts;
    const link = await local.get("link");
    const site = link === null ? null : sitePattern(link.base);
    const ids = [MARK_ID];
    const [held] = await scripting.getRegisteredContentScripts({ ids });
    const kept = held?.matches?.length === 1 && held.matches[0] === site;
    const old = new Set(kept ? [] : held?.matches);
    // The same site as now when only the port or the path is another.
    const leftSite = left === null ? null : sitePattern(left);
    if (leftSite !== null) old.add(leftSite);
    const cleared = await this.#unmarkOpen(old);
    if (kept) return { site, cleared };
    if (held !== undefined) await scripting.unregisterContentScripts({ ids });
    if (site !== null) {
      await scripting.registerContentScripts([
        {
          id: MARK_ID,
          matches: [site],
          js: [MARK_FILE],
          runAt: "document_start",
          allFrames: false,
          persistAcrossSessions: true,
        },
      ]);
    }
    return { site, cleared };
  }

  /** The runs begun, by their tab. */
  async #unmarkOpen(
    sites: ReadonlySet<string>,
  ): Promise<Map<number, Promise<unknown>>> {
    const cleared = new Map<number, Promise<unknown>>();
    for (const site of sites) {
      for (const id of await this.#open(site)) {
        cleared.set(id, this.#run(id, { func: unmarkPage }));
      }
    }
    return cleared;
  }

  /** The pages open before it was registered need no reload. */
  async #markOpen(
    site: string,
    cleared: ReadonlyMap<number, Promise<unknown>>,
  ): Promise<void> {
    for (const id of await this.#open(site)) {
      const mark = () => this.#run(id, { files: [MARK_FILE] });
      const first = cleared.get(id);
      if (first === undefined) void mark();
      else void first.then(mark);
    }
  }

  async #open(site: string): Promise<number[]> {
    const open = await this.#parts.tabs.query({ url: site });
    return open.flatMap(({ id }) => (id === undefined ? [] : [id]));
  }

  /** Not to be waited for in turn: a tab may be closed, or asleep. */
  #run(tabId: number, injected: Injected): Promise<unknown> {
    return this.#parts.scripting
      .executeScript({ target: { tabId }, ...injected })
      .catch(() => undefined);
  }
}
