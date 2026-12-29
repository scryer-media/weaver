// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useNextDataSelector } from "./next-data";
import { i2pBrowsingListed, type I2pBrowsingPresence } from "./parts-in-build";

/** Whether what sets up browsing I2P sites shows: only on a server whose build has it. */
export function useI2pBrowsingInBuild(): boolean {
  return useNextDataSelector((data) => data.i2pBrowsingInBuild);
}

/** Whether I2P sites can be browsed. The one way any screen asks. */
export function useI2pBrowsingPresence(): I2pBrowsingPresence {
  return useNextDataSelector((data) => data.i2pBrowsing);
}

/** Whether the navigation lists the I2P Browsing page. */
export function useI2pBrowsingListed(): boolean {
  return i2pBrowsingListed(useI2pBrowsingPresence());
}
