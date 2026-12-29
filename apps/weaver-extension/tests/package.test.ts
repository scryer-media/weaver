// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { manifest } from "../src/manifest.ts";

const root = join(import.meta.dirname, "..");
const read = (...path: string[]) => readFileSync(join(root, ...path), "utf8");
const messages = (locale: string): Record<string, { message: string }> =>
  JSON.parse(read("_locales", locale, "messages.json"));

const LOCALES =
  "cs da de el en es fi fr hu it ja ko nb nl pl pt_BR ro ru sr sv tr uk zh_CN zh_HK zh_TW".split(
    " ",
  );

test("every language has every string", () => {
  assert.deepEqual(readdirSync(join(root, "_locales")).sort(), LOCALES);
  const keys = Object.keys(messages("en")).sort();
  for (const locale of LOCALES) {
    const held = messages(locale);
    assert.deepEqual(Object.keys(held).sort(), keys, locale);
    for (const [key, { message }] of Object.entries(held)) {
      assert.notEqual(message.trim(), "", `${locale} ${key}`);
    }
    // The browsers' stores and lists cut it there.
    assert.ok((held.extDescription?.message.length ?? 0) <= 132, locale);
  }
});

test("every string is used, and every one used is there", () => {
  const sources = [
    ...readdirSync(join(root, "src")).map((name) => read("src", name)),
    ...readdirSync(join(root, "static")).map((name) => read("static", name)),
  ].join("\n");
  const keys = Object.keys(messages("en"));
  for (const [, key] of sources.matchAll(/data-(?:text|label)="(\w+)"/g)) {
    assert.ok(keys.includes(key ?? ""), key);
  }
  for (const key of keys) {
    assert.ok(
      sources.includes(`"${key}"`) || sources.includes(`__MSG_${key}__`),
      key,
    );
  }
});

test("the two manifests", () => {
  const both = [
    "proxy",
    "storage",
    "webRequest",
    "identity",
    "contextMenus",
    "notifications",
    "activeTab",
    "scripting",
    "downloads",
    "alarms",
  ];
  const chrome = manifest("chrome", "1.2.3");
  assert.equal(chrome.minimum_chrome_version, "123");
  const firefox = manifest("firefox", "1.2.3");
  assert.deepEqual(chrome.permissions, [...both, "webRequestAuthProvider"]);
  assert.deepEqual(firefox.permissions, [...both, "webRequestBlocking"]);
  assert.deepEqual(chrome.background, { service_worker: "background.js" });
  assert.deepEqual(firefox.background, { scripts: ["background.js"] });
  assert.ok("browser_specific_settings" in firefox);
  assert.ok(!("browser_specific_settings" in chrome));
  for (const held of [chrome, firefox]) {
    assert.equal(held.manifest_version, 3);
    assert.equal(held.version, "1.2.3");
    // Nothing else of the web is open to it once installed.
    assert.deepEqual(held.host_permissions, [
      "*://*.i2p/*",
      "http://weaver-i2p-check.invalid/*",
    ]);
    assert.deepEqual(held.content_scripts, [
      {
        matches: ["*://*.i2p/*"],
        js: ["catch-clicks.js"],
        run_at: "document_start",
        all_frames: true,
      },
    ]);
    assert.ok(!("web_accessible_resources" in held));
  }
});
