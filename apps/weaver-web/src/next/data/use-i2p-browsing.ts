// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { useEffect, useState } from "react";
import { i2pBrowserCheck, type I2pBrowserCheck } from "@/lib/i2p";
import { usePageVisible } from "@/lib/page-visible";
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

/**
 * Whether this browser uses the browser proxy, found when `checkHost` is known
 * and again each time the tab is shown. Null until then.
 */
export function useI2pBrowserCheck(
  checkHost: string | null,
): I2pBrowserCheck | null {
  const visible = usePageVisible();
  const [found, setFound] = useState<I2pBrowserCheck | null>(null);
  useEffect(() => {
    if (checkHost === null || !visible) return;
    let left = false;
    const check = () => {
      void i2pBrowserCheck(checkHost, window.location.protocol).then(
        (found) => {
          if (!left) setFound(found);
        },
      );
    };
    check();
    // The system's settings open over the page without hiding it, so coming
    // back to the window asks again.
    window.addEventListener("focus", check);
    return () => {
      left = true;
      window.removeEventListener("focus", check);
    };
  }, [checkHost, visible]);
  return found;
}
