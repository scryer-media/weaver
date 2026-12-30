// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { Target } from "./api.ts";
import { I2P_ORIGINS, I2P_SITES } from "./hosts.ts";

/** The manifest of each browser's build. */

/** What sending and linking need, and what the proxy needs, in both. */
const PERMISSIONS = [
  "proxy",
  "storage",
  "webRequest",
  "identity",
  "contextMenus",
  "notifications",
  "activeTab",
  "scripting",
  // A torrent a site hands over is taken from the browser's downloads.
  "downloads",
  // Whether what was sent has finished is asked once a minute, by an alarm.
  "alarms",
];

const ICONS = {
  16: "icons/16.png",
  32: "icons/32.png",
  48: "icons/48.png",
  128: "icons/128.png",
};

export function manifest(target: Target, version: string) {
  const shared = {
    manifest_version: 3,
    name: "Weaver",
    description: "__MSG_extDescription__",
    version,
    default_locale: "en",
    icons: ICONS,
    action: {
      default_title: "Weaver",
      default_popup: "popup.html",
      default_icon: ICONS,
    },
    options_ui: { page: "options.html", open_in_tab: true },
    omnibox: { keyword: "weaver" },
    host_permissions: I2P_ORIGINS,
    optional_host_permissions: ["http://*/*", "https://*/*"],
    content_scripts: [
      {
        matches: [I2P_SITES],
        js: ["catch-clicks.js"],
        run_at: "document_start",
        // A frame is judged by its own address, as a page is.
        all_frames: true,
      },
    ],
    // Said in full: Firefox's own turns http into https, and many a Weaver on
    // a home network has only http.
    content_security_policy: {
      extension_pages: "script-src 'self'; object-src 'self'",
    },
  };
  switch (target) {
    case "chrome":
      return {
        ...shared,
        // The first with `light-dark()`, which every colour is written in.
        minimum_chrome_version: "123",
        permissions: [...PERMISSIONS, "webRequestAuthProvider"],
        background: { service_worker: "background.js" },
      };
    case "firefox":
      return {
        ...shared,
        browser_specific_settings: {
          gecko: {
            id: "weaver-extension@scryer.media",
            strict_min_version: "128.0",
            // It talks to the linked Weaver and through its proxy, and to
            // nothing else.
            data_collection_permissions: { required: ["none"] },
          },
        },
        permissions: [...PERMISSIONS, "webRequestBlocking"],
        background: { scripts: ["background.js"] },
      };
  }
}
