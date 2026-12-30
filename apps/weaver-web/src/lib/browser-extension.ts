// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/** The Weaver browser extension, as far as a page of Weaver's can tell. */

/** What the extension sets on the pages of the Weaver it is linked to. */
export const EXTENSION_ATTRIBUTE = "data-weaver-extension";

export type BrowserExtension =
  { kind: "NOT_FOUND" } | { kind: "LINKED"; version: string };

/** The one reading of the attribute; null is a page without it. */
export function readBrowserExtension(mark: string | null): BrowserExtension {
  return mark === null || mark === ""
    ? { kind: "NOT_FOUND" }
    : { kind: "LINKED", version: mark };
}

export const browserExtensionKey: Record<BrowserExtension["kind"], string> = {
  LINKED: "next.i2p.browsing.extensionLinked",
  NOT_FOUND: "next.i2p.browsing.extensionNotFound",
};

export type BrowserFamily = "CHROME" | "FIREFOX" | "OTHER";

type StoreFamily = Exclude<BrowserFamily, "OTHER">;

/** Filled in when the store listings exist. */
export const EXTENSION_STORES: Record<StoreFamily, string | null> = {
  CHROME: null,
  FIREFOX: null,
};

/** Whether any store has it: until one does, Weaver says nothing of it. */
export function extensionOffered(
  stores: Record<StoreFamily, string | null> = EXTENSION_STORES,
): boolean {
  return Object.values(stores).some((address) => address !== null);
}

/** Which store's extensions a browser takes, by the name it gives itself. */
export function browserFamily(userAgent: string): BrowserFamily {
  // The extension is for desktop browsers.
  if (/\b(?:Android|Mobile)\b/.test(userAgent)) return "OTHER";
  if (/\bFirefox\//.test(userAgent)) return "FIREFOX";
  return /\b(?:Chrome|Chromium)\//.test(userAgent) ? "CHROME" : "OTHER";
}

/** Where to get the extension; null when it is there, or no store has it. */
export function extensionStoreHref(
  extension: BrowserExtension,
  family: BrowserFamily,
  stores: Record<StoreFamily, string | null> = EXTENSION_STORES,
): string | null {
  switch (extension.kind) {
    case "LINKED":
      return null;
    case "NOT_FOUND":
      return family === "OTHER" ? null : stores[family];
  }
}
