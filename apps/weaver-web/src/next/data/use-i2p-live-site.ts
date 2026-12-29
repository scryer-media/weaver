// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createContext, useContext, type RefObject } from "react";
import type { FailedRequest } from "@/lib/refusal";
import {
  i2pBrowsingTo,
  type I2pLiveSite,
  type I2pSiteOpened,
} from "./i2p-live-site";

/** The open I2P site, and what the pages do with it. */
export interface I2pLiveSiteState {
  site: I2pLiveSite | null;
  /** What the daemon opened it with; null until then. */
  opened: I2pSiteOpened | null;
  /** Why the daemon did not open it, when last asked. */
  error: FailedRequest | null;
  /** Its frame has its page in. */
  loaded: boolean;
  frame: RefObject<HTMLIFrameElement | null>;
  /** The element its frame is laid over while its page is shown. */
  place: (element: HTMLElement | null) => void;
  show: (host: string, path: string) => void;
  hide: () => void;
  reload: (host: string) => void;
  close: () => void;
}

export const I2pLiveSiteContext = createContext<I2pLiveSiteState | null>(null);

export function useI2pLiveSite(): I2pLiveSiteState {
  const live = useContext(I2pLiveSiteContext);
  if (live === null) {
    throw new Error("useI2pLiveSite must be used within I2pLiveSiteProvider");
  }
  return live;
}

/** Where the navigation's I2P Browsing entry leads. */
export function useI2pBrowsingTo(): string {
  return i2pBrowsingTo(useContext(I2pLiveSiteContext)?.site ?? null);
}
