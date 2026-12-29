// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { createContext, useContext } from "react";
import {
  i2pBrowsingTo,
  NO_I2P_LIVE,
  type I2pLive,
  type I2pLiveChange,
} from "./i2p-live-site";

/** The I2P browser's tabs, and what the pages do with them. */
export interface I2pLiveState {
  live: I2pLive;
  /** The element the active tab's frame is laid over while it is shown. */
  place: (element: HTMLElement | null) => void;
  change: (change: I2pLiveChange) => void;
}

export const I2pLiveContext = createContext<I2pLiveState | null>(null);

export function useI2pLive(): I2pLiveState {
  const live = useContext(I2pLiveContext);
  if (live === null) {
    throw new Error("useI2pLive must be used within I2pLiveSiteProvider");
  }
  return live;
}

/** Where the navigation's I2P Browsing entry leads. */
export function useI2pBrowsingTo(): string {
  return i2pBrowsingTo(useContext(I2pLiveContext)?.live ?? NO_I2P_LIVE);
}
