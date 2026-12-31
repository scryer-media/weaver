// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { drawnAppearance } from "../../lib/android-bridge.ts";

/** What gives the pages of I2P sites their colours, as the daemon has it. */
export const I2P_SITE_COLORS = ["SITES", "REWRITTEN", "DARK_READER"] as const;

export type I2pSiteColors = (typeof I2P_SITE_COLORS)[number];

/** The scheme that a page is brought to. */
export type I2pColorScheme = "LIGHT" | "DARK";

/** What the daemon is to show the pages of a site in. */
export interface I2pLook {
  colors: I2pSiteColors;
  scheme: I2pColorScheme;
}

export const I2P_COLORS_KEY = "weaver.ui.i2p-colors";

/** Pages match the theme until this browser is told otherwise. */
export const I2P_COLORS_DEFAULT: I2pSiteColors = "REWRITTEN";

/** What this browser last chose. */
export function keptI2pColors(
  storage: () => Storage = () => window.localStorage,
): I2pSiteColors {
  let kept: string | null;
  try {
    kept = storage().getItem(I2P_COLORS_KEY);
  } catch {
    return I2P_COLORS_DEFAULT;
  }
  return (
    I2P_SITE_COLORS.find((colors) => colors === kept) ?? I2P_COLORS_DEFAULT
  );
}

export function keepI2pColors(
  colors: I2pSiteColors,
  storage: () => Storage = () => window.localStorage,
): void {
  try {
    storage().setItem(I2P_COLORS_KEY, colors);
  } catch {
    // Storage can be blocked; the choice then lasts until the page reloads.
  }
}

/** The scheme of Weaver's theme as it is drawn; dark until it is known. */
export function i2pSchemeOf(drawn: { dark: boolean } | null): I2pColorScheme {
  return drawn?.dark === false ? "LIGHT" : "DARK";
}

/** What to open sites in now. */
export function i2pLookNow(): I2pLook {
  return { colors: keptI2pColors(), scheme: i2pSchemeOf(drawnAppearance()) };
}

export type I2pPageBase = "WHITE" | "DARK";

/**
 * What a page in `look` is drawn on where it names no background: white, as a
 * site expects, or the base of the scheme that it is brought to.
 */
export function i2pPageBase({ colors, scheme }: I2pLook): I2pPageBase {
  switch (colors) {
    case "SITES":
      return "WHITE";
    case "REWRITTEN":
    case "DARK_READER":
      return scheme === "DARK" ? "DARK" : "WHITE";
  }
}
