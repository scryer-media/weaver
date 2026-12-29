// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { BrowsingState } from "./browsing.ts";
import type { Login, ProxyAddress, ProxyConfig } from "./hosts.ts";
import type { Batch, SendResult } from "./send.ts";

/** What the extension keeps, by the storage it is in. */

export interface Link {
  base: string;
  tokenEndpoint: string;
  revocationEndpoint: string;
  clientId: string;
  accessToken: string;
  refreshToken: string;
  /** Epoch milliseconds. */
  expiresAt: number;
}

/** Kept on disk. */
export interface LocalItems {
  link: Link;
  /** Weaver ended the last link. */
  linkEnded: boolean;
  /** The proxy typed in the options page, used while there is no link. */
  manual: ProxyAddress;
  /** The proxy of the linked Weaver, as it last said. */
  weaverProxy: ProxyConfig;
  login: Login;
  /** On when it was never switched. */
  switchedOn: boolean;
  askFirst: boolean;
  /** On when it was never switched. */
  catchClicks: boolean;
  /** The proxy in use. */
  proxy: ProxyConfig;
}

/** Kept in memory until the browser closes. */
export interface SessionItems {
  state: BrowsingState;
  /** The proxy turned down the login held. */
  loginRefused: boolean;
  results: SendResult[];
  /** Waits for the browser to allow the sites it is on. */
  pending: { at: number; batch: Batch };
  /** By the id of the view that asks how to send each. */
  asking: Record<string, Batch>;
  categories: { at: number; names: string[] };
}

export interface Area {
  get(key: string): Promise<Record<string, unknown>>;
  set(items: Record<string, unknown>): Promise<void>;
  remove(keys: string[]): Promise<void>;
}

/** One storage, with the type of each item it holds. */
export class Store<Items extends object> {
  readonly #area: Area;

  constructor(area: Area) {
    this.#area = area;
  }

  // Only this class writes the area, and `set` takes each item as its type.
  async get<K extends keyof Items & string>(key: K): Promise<Items[K] | null> {
    const held = await this.#area.get(key);
    return (held[key] as Items[K] | undefined) ?? null;
  }

  set(items: Partial<Items>): Promise<void> {
    return this.#area.set(items as Record<string, unknown>);
  }

  remove(...keys: (keyof Items & string)[]): Promise<void> {
    return this.#area.remove(keys);
  }
}
