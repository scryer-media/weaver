// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  browserExtensionKey,
  browserFamily,
  EXTENSION_STORES,
  extensionOffered,
  extensionStoreHref,
  readBrowserExtension,
} from "../src/lib/browser-extension.ts";
import { nextEn } from "../src/next/i18n/en.ts";

test("the mark on the page is the extension's version", () => {
  assert.deepEqual(readBrowserExtension("0.1.0"), {
    kind: "LINKED",
    version: "0.1.0",
  });
  assert.deepEqual(readBrowserExtension(null), { kind: "NOT_FOUND" });
  assert.deepEqual(readBrowserExtension(""), { kind: "NOT_FOUND" });
  assert.equal(nextEn[browserExtensionKey.LINKED], "Linked");
  assert.equal(nextEn[browserExtensionKey.NOT_FOUND], "Not found");
});

const CHROME =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36";
const FIREFOX =
  "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0";

test("a browser's family is the store it installs from", () => {
  for (const [userAgent, family] of [
    [CHROME, "CHROME"],
    [`${CHROME} Edg/140.0.0.0`, "CHROME"],
    [FIREFOX, "FIREFOX"],
    // Safari.
    [
      "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15",
      "OTHER",
    ],
    // Phones, whose browsers take no such extension.
    [
      "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Mobile Safari/537.36",
      "OTHER",
    ],
    [
      "Mozilla/5.0 (Android 15; Mobile; rv:140.0) Gecko/140.0 Firefox/140.0",
      "OTHER",
    ],
    ["", "OTHER"],
  ] as const) {
    assert.equal(browserFamily(userAgent), family, userAgent);
  }
});

test("the link is there only with an address, and while nothing is found", () => {
  const missing = readBrowserExtension(null);
  const stores = { CHROME: "https://store.test/weaver", FIREFOX: null };
  assert.equal(extensionStoreHref(missing, "CHROME", stores), stores.CHROME);
  assert.equal(extensionStoreHref(missing, "FIREFOX", stores), null);
  assert.equal(extensionStoreHref(missing, "OTHER", stores), null);
  assert.equal(
    extensionStoreHref(readBrowserExtension("0.1.0"), "CHROME", stores),
    null,
  );
  // No listing exists yet.
  assert.deepEqual(EXTENSION_STORES, { CHROME: null, FIREFOX: null });
  assert.equal(extensionStoreHref(missing, "CHROME"), null);
  assert.equal(extensionStoreHref(missing, "FIREFOX"), null);
});

test("the extension is offered once a store has it", () => {
  assert.equal(extensionOffered({ CHROME: null, FIREFOX: null }), false);
  assert.equal(
    extensionOffered({ CHROME: "https://store.test/weaver", FIREFOX: null }),
    true,
  );
  // None has it yet, so the settings say nothing of it.
  assert.equal(extensionOffered(), false);
});
