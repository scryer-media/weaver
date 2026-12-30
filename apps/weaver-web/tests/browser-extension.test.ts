// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import test from "node:test";
import {
  browserExtensionKey,
  browserFamily,
  EXTENSION_FILE,
  EXTENSION_FILES,
  EXTENSION_STORES,
  extensionShown,
  extensionSource,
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

test("the link is there only with a source, and while nothing is found", () => {
  const missing = readBrowserExtension(null);
  const stores = { CHROME: "https://store.test/weaver", FIREFOX: null };
  const none = { CHROME: null, FIREFOX: null };
  const store = { kind: "STORE", href: stores.CHROME };
  assert.deepEqual(extensionSource(missing, "CHROME", stores, none), store);
  assert.equal(extensionSource(missing, "FIREFOX", stores, none), null);
  assert.equal(extensionSource(missing, "OTHER", stores, none), null);
  assert.equal(
    extensionSource(readBrowserExtension("0.1.0"), "CHROME", stores, none),
    null,
  );
  // No listing exists yet, and a test is no build with the file.
  assert.deepEqual(EXTENSION_STORES, none);
  assert.deepEqual(EXTENSION_FILES, none);
  assert.equal(extensionSource(missing, "CHROME"), null);
  assert.equal(extensionSource(missing, "FIREFOX"), null);
});

test("Firefox installs the file this Weaver serves, a store first", () => {
  const missing = readBrowserExtension(null);
  const none = { CHROME: null, FIREFOX: null };
  const files = { CHROME: null, FIREFOX: EXTENSION_FILE };
  assert.deepEqual(extensionSource(missing, "FIREFOX", none, files), {
    kind: "FILE",
    path: "weaver-extension.xpi",
  });
  assert.equal(extensionSource(missing, "CHROME", none, files), null);
  const listed = { CHROME: null, FIREFOX: "https://store.test/firefox" };
  assert.deepEqual(extensionSource(missing, "FIREFOX", listed, files), {
    kind: "STORE",
    href: listed.FIREFOX,
  });
});

test("the extension is shown where it is linked or can be had", () => {
  const none = { CHROME: null, FIREFOX: null };
  const file = { CHROME: null, FIREFOX: EXTENSION_FILE };
  const missing = { kind: "NOT_FOUND" } as const;
  const shown = (family: "CHROME" | "FIREFOX" | "OTHER") =>
    extensionShown(missing, extensionSource(missing, family, none, file));
  // Only Firefox installs the file this Weaver serves.
  assert.equal(shown("FIREFOX"), true);
  assert.equal(shown("CHROME"), false);
  assert.equal(shown("OTHER"), false);
  // One that has it is told so, wherever it came from.
  assert.equal(
    extensionShown({ kind: "LINKED", version: "0.1.0" }, null),
    true,
  );
  assert.equal(
    nextEn["next.i2p.browsing.getExtension"],
    "Install the Weaver extension for I2P browsing",
  );
});
