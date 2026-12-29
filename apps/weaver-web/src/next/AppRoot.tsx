// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { RouterProvider } from "react-router/dom";
import { NextDataProvider } from "./data/next-data";
import { FirstRunGate } from "./features/FirstRunGate";
import { I2pLiveSiteProvider } from "./features/I2pLiveSite";
import { SecurityUpgradeNotice } from "./features/SecurityUpgradeNotice";
import { nextRouter } from "./router";

/**
 * Root of the interface, below the gates and providers `App` owns.
 *
 * A new install is walked through first-run setup before any of the interface
 * mounts, and an install still on the access settings from before 0.12.0 is
 * told how to move once.
 */
export function AppRoot() {
  return (
    <FirstRunGate>
      <NextDataProvider>
        <I2pLiveSiteProvider>
          <RouterProvider router={nextRouter} useTransitions={false} />
        </I2pLiveSiteProvider>
      </NextDataProvider>
      <SecurityUpgradeNotice />
    </FirstRunGate>
  );
}
